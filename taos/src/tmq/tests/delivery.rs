use std::collections::{BTreeMap, BTreeSet};

use taos_query::common::{AlterType, JsonMeta, MetaCreate, MetaDrop, MetaUnit};
use taos_query::RawBlock;

pub(super) const CREATED_TABLES: &[&str] = &["stb1", "tb0", "tb1", "stb2", "tb2", "tb3", "table"];

// 与测试夹具中的每条 ALTER 对应；批量元数据中的每个操作都必须被观察到。
pub(super) const ALTERATIONS: &[(&str, AlterType, &str)] = &[
    ("stb1", AlterType::AddColumn, "new1"),
    ("stb1", AlterType::AddColumn, "new2"),
    ("stb1", AlterType::AddColumn, "new10"),
    ("stb1", AlterType::ModifyColumnLength, "new10"),
    ("stb1", AlterType::DropColumn, "new10"),
    ("stb1", AlterType::DropColumn, "new2"),
    ("stb1", AlterType::DropColumn, "new1"),
    ("stb2", AlterType::AddTag, "new1"),
    ("stb2", AlterType::RenameTag, "new1"),
    ("stb2", AlterType::ModifyTagLength, "t10"),
    ("stb2", AlterType::DropTag, "new1_new"),
    ("table", AlterType::AddColumn, "new1"),
    ("table", AlterType::AddColumn, "new2"),
    ("table", AlterType::AddColumn, "new10"),
    ("table", AlterType::ModifyColumnLength, "new10"),
    ("table", AlterType::RenameColumn, "new10"),
    ("table", AlterType::DropColumn, "new10_new"),
    ("table", AlterType::DropColumn, "new2"),
    ("table", AlterType::DropColumn, "new1"),
];

#[derive(Debug, PartialEq, Eq, PartialOrd, Ord)]
enum SchemaEvent {
    Create(String),
    Alter(String, u8, String),
    Drop(String),
}

/// 消费测试的完成条件；空轮询或部分投递都不能视为成功。
#[derive(Debug)]
pub(super) struct Delivery {
    rows: BTreeMap<String, usize>,
    schema: BTreeSet<SchemaEvent>,
}

impl Delivery {
    pub(super) fn new(
        rows: &[(&str, usize)],
        created: &[&str],
        altered: &[(&str, AlterType, &str)],
        dropped: &[&str],
    ) -> Self {
        assert!(rows.iter().all(|(_, count)| *count > 0));
        Self {
            rows: rows
                .iter()
                .map(|(table, n)| ((*table).into(), *n))
                .collect(),
            schema: created
                .iter()
                .map(|table| SchemaEvent::Create((*table).into()))
                .chain(altered.iter().map(|(table, kind, column)| {
                    SchemaEvent::Alter((*table).into(), *kind as u8, (*column).into())
                }))
                .chain(
                    dropped
                        .iter()
                        .map(|table| SchemaEvent::Drop((*table).into())),
                )
                .collect(),
        }
    }

    pub(super) fn record_meta(&mut self, meta: &JsonMeta) {
        for unit in meta {
            match unit {
                MetaUnit::Create(
                    MetaCreate::Super { table_name, .. }
                    | MetaCreate::Child { table_name, .. }
                    | MetaCreate::Normal { table_name, .. },
                ) => {
                    self.schema.remove(&SchemaEvent::Create(table_name.clone()));
                }
                MetaUnit::Alter(alter) => {
                    self.schema.remove(&SchemaEvent::Alter(
                        alter.table_name.clone(),
                        alter.alter_type as u8,
                        alter.field.name().into(),
                    ));
                }
                MetaUnit::Drop(MetaDrop::Super { table_name }) => {
                    self.schema.remove(&SchemaEvent::Drop(table_name.clone()));
                }
                MetaUnit::Drop(MetaDrop::Other { table_name_list }) => {
                    for table in table_name_list {
                        self.schema.remove(&SchemaEvent::Drop(table.clone()));
                    }
                }
                MetaUnit::Delete(_) => {}
            }
        }
    }

    pub(super) fn record_block(&mut self, block: &RawBlock) {
        self.record_rows(block.table_name().expect("TMQ table name"), block.nrows());
    }

    fn record_rows(&mut self, table: &str, count: usize) {
        if count == 0 {
            return;
        }
        let remaining = self
            .rows
            .get_mut(table)
            .expect("unexpected or duplicate rows");
        *remaining = remaining.checked_sub(count).expect("too many rows");
        if *remaining == 0 {
            self.rows.remove(table);
        }
    }

    pub(super) fn is_complete(&self) -> bool {
        self.rows.is_empty() && self.schema.is_empty()
    }
}

#[test]
fn partial_delivery_is_not_completion() {
    let mut delivery = Delivery::new(&[("tb0", 2), ("tb1", 1)], &[], &[], &["table"]);
    assert!(!delivery.is_complete());
    delivery.record_rows("tb0", 1);
    delivery.record_rows("tb1", 1);
    assert!(!delivery.is_complete());
    delivery.record_rows("tb0", 1);
    assert!(!delivery.is_complete());
    delivery.record_meta(&JsonMeta::Single(MetaUnit::Drop(MetaDrop::Other {
        table_name_list: vec!["table".into()],
    })));
    assert!(delivery.is_complete());
}

#[test]
fn metadata_batches_must_cover_every_expected_event() {
    let mut delivery = Delivery::new(&[], &["table"], &[], &["tb0", "tb1"]);
    delivery.record_meta(&JsonMeta::Plural {
        tmq_meta_version: "1".into(),
        metas: vec![
            MetaUnit::Create(MetaCreate::Normal {
                table_name: "table".into(),
                columns: vec![],
            }),
            MetaUnit::Drop(MetaDrop::Other {
                table_name_list: vec!["tb0".into()],
            }),
        ],
    });
    assert!(!delivery.is_complete());
    delivery.record_meta(&JsonMeta::Single(MetaUnit::Drop(MetaDrop::Other {
        table_name_list: vec!["tb1".into()],
    })));
    assert!(delivery.is_complete());
}

#[test]
#[should_panic(expected = "too many rows")]
fn excess_rows_are_rejected() {
    Delivery::new(&[("tb0", 1)], &[], &[], &[]).record_rows("tb0", 2);
}

#[test]
#[should_panic(expected = "unexpected or duplicate rows")]
fn duplicate_delivery_is_rejected() {
    let mut delivery = Delivery::new(&[("tb0", 1)], &[], &[], &[]);
    delivery.record_rows("tb0", 1);
    delivery.record_rows("tb0", 1);
}
