//! Physical Kafka topic identity. rust-rdkafka 0.39 exposes DescribeConfigs but
//! not DescribeTopics; use the pinned librdkafka API behind a small owned shim.
//! https://docs.confluent.io/platform/current/clients/librdkafka/html/rdkafka_8h.html
use crate::IngestError;
use rdkafka::{
    admin::{AdminClient, AdminOptions, ResourceSpecifier},
    bindings as ffi,
    client::DefaultClientContext,
    config::ClientConfig,
    error::KafkaError,
};
use std::{
    ffi::{CStr, CString},
    ptr::NonNull,
    sync::Arc,
    time::Duration,
};

const REQUEST_MS: i32 = 5_000;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TopicSnapshot {
    pub topic_id: uuid::Uuid,
    pub partitions: Vec<i32>,
}

#[derive(Debug, Clone)]
pub struct TopicInspector {
    client: Arc<AdminClient<DefaultClientContext>>,
}

impl TopicInspector {
    pub fn new(brokers: &str) -> Result<Self, IngestError> {
        let client = ClientConfig::new()
            .set("bootstrap.servers", brokers)
            .set("socket.timeout.ms", "5000")
            .create()?;
        Ok(Self {
            client: Arc::new(client),
        })
    }

    /// Fresh broker request, not the consumer's potentially cached metadata.
    pub async fn describe(&self, topic: &str) -> Result<TopicSnapshot, IngestError> {
        let client = self.client.clone();
        let topic = topic.to_owned();
        tokio::task::spawn_blocking(move || describe_native(&client, &topic))
            .await
            .map_err(|e| IngestError::Config(format!("topic inspection task failed: {e}")))?
    }

    pub async fn require_append_time(&self, topic: &str) -> Result<(), IngestError> {
        let opts =
            AdminOptions::new().request_timeout(Some(Duration::from_millis(REQUEST_MS as u64)));
        let resources = [ResourceSpecifier::Topic(topic)];
        let mut result = self.client.describe_configs(&resources, &opts).await?;
        let config = result
            .pop()
            .ok_or_else(|| IngestError::Config("Kafka returned no topic configuration".into()))?
            .map_err(KafkaError::AdminOp)?;
        if config
            .get("message.timestamp.type")
            .and_then(|entry| entry.value.as_deref())
            != Some("LogAppendTime")
        {
            return Err(IngestError::Config(format!(
                "topic {topic} must expose message.timestamp.type=LogAppendTime"
            )));
        }
        Ok(())
    }
}

/// Own one native allocation and call its matching destructor on every path.
struct Native<T> {
    ptr: NonNull<T>,
    destroy: unsafe extern "C" fn(*mut T),
}
impl<T> Native<T> {
    fn new(ptr: *mut T, destroy: unsafe extern "C" fn(*mut T)) -> Result<Self, IngestError> {
        Ok(Self {
            ptr: NonNull::new(ptr)
                .ok_or_else(|| IngestError::Config("Kafka native allocation failed".into()))?,
            destroy,
        })
    }
    fn ptr(&self) -> *mut T {
        self.ptr.as_ptr()
    }
}
impl<T> Drop for Native<T> {
    fn drop(&mut self) {
        // SAFETY: constructors pair an owned non-null allocation with its C
        // destructor. The shim never transfers or duplicates this ownership.
        unsafe {
            (self.destroy)(self.ptr());
        }
    }
}

fn describe_native(
    client: &AdminClient<DefaultClientContext>,
    topic: &str,
) -> Result<TopicSnapshot, IngestError> {
    let topic_c =
        CString::new(topic).map_err(|_| IngestError::Config("topic contains a NUL byte".into()))?;
    // SAFETY: client outlives this blocking call. Each native allocation has one
    // RAII owner. Pointers borrowed from the event are checked and copied into
    // Rust values before the event is destroyed. The private queue cannot race
    // rust-rdkafka's admin-event polling thread. Requests and queue waits are bounded.
    unsafe {
        let client = client.inner().native_ptr();
        let queue = Native::new(ffi::rd_kafka_queue_new(client), ffi::rd_kafka_queue_destroy)?;
        let mut names = [topic_c.as_ptr()];
        let topics = Native::new(
            ffi::rd_kafka_TopicCollection_of_topic_names(names.as_mut_ptr(), 1),
            ffi::rd_kafka_TopicCollection_destroy,
        )?;
        let options = Native::new(
            ffi::rd_kafka_AdminOptions_new(
                client,
                ffi::rd_kafka_admin_op_t::RD_KAFKA_ADMIN_OP_DESCRIBETOPICS,
            ),
            ffi::rd_kafka_AdminOptions_destroy,
        )?;
        let mut error = [0i8; 512];
        let code = ffi::rd_kafka_AdminOptions_set_request_timeout(
            options.ptr(),
            REQUEST_MS,
            error.as_mut_ptr(),
            error.len(),
        );
        if code != ffi::rd_kafka_resp_err_t::RD_KAFKA_RESP_ERR_NO_ERROR {
            return Err(KafkaError::AdminOp(code.into()).into());
        }
        ffi::rd_kafka_DescribeTopics(client, topics.ptr(), options.ptr(), queue.ptr());
        let event_ptr = ffi::rd_kafka_queue_poll(queue.ptr(), REQUEST_MS + 1_000);
        if event_ptr.is_null() {
            return Err(IngestError::Config(format!(
                "topic inspection timed out for {topic}"
            )));
        }
        let event = Native::new(event_ptr, ffi::rd_kafka_event_destroy)?;
        let code = ffi::rd_kafka_event_error(event.ptr());
        if code != ffi::rd_kafka_resp_err_t::RD_KAFKA_RESP_ERR_NO_ERROR {
            return Err(KafkaError::AdminOp(code.into()).into());
        }
        let result = ffi::rd_kafka_event_DescribeTopics_result(event.ptr());
        if result.is_null() {
            return Err(IngestError::Config(
                "Kafka returned an unexpected admin event".into(),
            ));
        }
        let mut count = 0;
        let descriptions = ffi::rd_kafka_DescribeTopics_result_topics(result, &mut count);
        if count != 1 || descriptions.is_null() || (*descriptions).is_null() {
            return Err(IngestError::Config(
                "Kafka returned an invalid topic description".into(),
            ));
        }
        let description = *descriptions;
        let error = ffi::rd_kafka_TopicDescription_error(description);
        if !error.is_null()
            && ffi::rd_kafka_error_code(error)
                != ffi::rd_kafka_resp_err_t::RD_KAFKA_RESP_ERR_NO_ERROR
        {
            return Err(IngestError::Config(format!(
                "topic {topic}: {}",
                CStr::from_ptr(ffi::rd_kafka_error_string(error)).to_string_lossy()
            )));
        }
        let name = ffi::rd_kafka_TopicDescription_name(description);
        if name.is_null() || CStr::from_ptr(name).to_bytes() != topic.as_bytes() {
            return Err(IngestError::Config(
                "Kafka described a different topic".into(),
            ));
        }
        let id = ffi::rd_kafka_TopicDescription_topic_id(description);
        if id.is_null() {
            return Err(IngestError::Config(
                "broker must expose a physical topic UUID".into(),
            ));
        }
        let topic_id = uuid::Uuid::from_u64_pair(
            ffi::rd_kafka_Uuid_most_significant_bits(id) as u64,
            ffi::rd_kafka_Uuid_least_significant_bits(id) as u64,
        );
        if topic_id.is_nil() {
            return Err(IngestError::Config(
                "broker must expose a nonzero physical topic UUID".into(),
            ));
        }
        let parts = ffi::rd_kafka_TopicDescription_partitions(description, &mut count);
        if count == 0 || parts.is_null() {
            return Err(IngestError::Config(format!(
                "topic {topic} has no partitions"
            )));
        }
        let mut partitions = Vec::with_capacity(count);
        for part in std::slice::from_raw_parts(parts, count) {
            if part.is_null() {
                return Err(IngestError::Config(
                    "Kafka returned a null partition".into(),
                ));
            }
            partitions.push(ffi::rd_kafka_TopicPartitionInfo_partition(*part));
        }
        partitions.sort_unstable();
        if partitions[0] < 0 || partitions.windows(2).any(|p| p[0] == p[1]) {
            return Err(IngestError::Config(
                "Kafka returned invalid partition IDs".into(),
            ));
        }
        Ok(TopicSnapshot {
            topic_id,
            partitions,
        })
    }
}
