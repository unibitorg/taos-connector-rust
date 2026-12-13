//! 真实 TDengine 集成测试，按消费行为组织；需要本机服务与客户端动态库。

#[path = "tmq/metadata.rs"]
mod metadata;
#[path = "tmq/offsets.rs"]
mod offsets;
#[path = "tmq/raw_blocks.rs"]
mod raw_blocks;
#[path = "tmq/records.rs"]
mod records;
