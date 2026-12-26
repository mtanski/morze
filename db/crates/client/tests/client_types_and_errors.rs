use std::io;

use morzedb_client::{params, try_params, FromRow, FromSql, MorzeDbError, Row, SqlValue, ToSql};
use morzedb_proto::{ErrorCode, RpcErrorPayload};

#[derive(Debug, PartialEq)]
struct User {
    id: i64,
    age: i32,
    score: f64,
    active: bool,
    name: String,
    avatar: Vec<u8>,
    nickname: Option<String>,
}

impl FromRow for User {
    fn from_row(row: &Row) -> Result<Self, MorzeDbError> {
        Ok(Self {
            id: row.get_by_name("id")?,
            age: row.get_by_name("age")?,
            score: row.get_by_name("score")?,
            active: row.get_by_name("active")?,
            name: row.get_by_name("name")?,
            avatar: row.get_by_name("avatar")?,
            nickname: row.get_by_name("nickname")?,
        })
    }
}

#[test]
fn params_macro_and_to_sql_roundtrip() {
    let empty = params![];
    assert!(empty.is_empty());

    let p = params![
        42_i64,
        7_i32,
        100_u64,
        3.5_f64,
        true,
        false,
        "alice",
        String::from("bob"),
        &b"raw"[..],
        vec![1_u8, 2, 3],
        Option::<i64>::Some(9),
        Option::<i64>::None,
    ];
    assert_eq!(p.len(), 12);
    assert_eq!(p[0], SqlValue::Int(42));
    assert_eq!(p[1], SqlValue::Int(7));
    assert_eq!(p[2], SqlValue::Int(100));
    assert_eq!(p[3], SqlValue::Real(3.5));
    assert_eq!(p[4], SqlValue::Int(1));
    assert_eq!(p[5], SqlValue::Int(0));
    assert_eq!(p[6], SqlValue::Text("alice".to_string()));
    assert_eq!(p[7], SqlValue::Text("bob".to_string()));
    assert_eq!(p[8], SqlValue::Blob(b"raw".to_vec()));
    assert_eq!(p[9], SqlValue::Blob(vec![1, 2, 3]));
    assert_eq!(p[10], SqlValue::Int(9));
    assert_eq!(p[11], SqlValue::Null);
}

#[test]
fn u64_overflow_returns_invalid_argument() {
    let too_big = u64::MAX;
    let err = too_big.to_sql().unwrap_err();
    assert!(matches!(err, MorzeDbError::InvalidArgument(_)));
    assert!(!err.is_retryable());
}

#[test]
fn try_params_macro_handles_empty_valid_and_overflow() {
    assert!(try_params![].unwrap().is_empty());

    let ok = try_params![1_i64, "two", true].unwrap();
    assert_eq!(ok.len(), 3);
    assert_eq!(ok[0], SqlValue::Int(1));
    assert_eq!(ok[1], SqlValue::Text("two".to_string()));
    assert_eq!(ok[2], SqlValue::Int(1));

    let err = try_params![1_i64, u64::MAX].unwrap_err();
    assert!(matches!(err, MorzeDbError::InvalidArgument(_)));
}

#[test]
fn from_sql_and_from_row_roundtrip() {
    let row = Row::new(
        vec![
            "id".to_string(),
            "age".to_string(),
            "score".to_string(),
            "active".to_string(),
            "name".to_string(),
            "avatar".to_string(),
            "nickname".to_string(),
        ],
        vec![
            SqlValue::Int(101),
            SqlValue::Int(30),
            SqlValue::Real(98.5),
            SqlValue::Int(1),
            SqlValue::Text("ada".to_string()),
            SqlValue::Blob(vec![0xde, 0xad]),
            SqlValue::Null,
        ],
    );

    assert_eq!(row.len(), 7);
    assert!(!row.is_empty());
    assert_eq!(row.columns()[0], "id");
    assert_eq!(row.get::<i64>(0).unwrap(), 101);
    assert_eq!(row.get_by_name::<Option<String>>("nickname").unwrap(), None);

    let user = User::from_row(&row).unwrap();
    assert_eq!(
        user,
        User {
            id: 101,
            age: 30,
            score: 98.5,
            active: true,
            name: "ada".to_string(),
            avatar: vec![0xde, 0xad],
            nickname: None,
        }
    );
}

#[test]
fn type_mismatch_and_missing_column_errors() {
    let row = Row::new(
        vec!["name".to_string(), "flag".to_string(), "small".to_string()],
        vec![
            SqlValue::Text("not-a-number".to_string()),
            SqlValue::Int(2),
            SqlValue::Int(i64::MAX),
        ],
    );

    let err = row.get_by_name::<i64>("name").unwrap_err();
    match err {
        MorzeDbError::TypeMismatch {
            column,
            expected,
            got,
        } => {
            assert_eq!(column, "name");
            assert_eq!(expected, "INT");
            assert_eq!(got, "TEXT");
        }
        other => panic!("expected TypeMismatch, got {other:?}"),
    }

    assert!(matches!(
        row.get_by_name::<bool>("flag"),
        Err(MorzeDbError::InvalidArgument(_))
    ));
    assert!(matches!(
        row.get_by_name::<i32>("small"),
        Err(MorzeDbError::InvalidArgument(_))
    ));
    assert!(matches!(
        row.get_by_name::<String>("missing"),
        Err(MorzeDbError::InvalidArgument(_))
    ));
    assert!(matches!(
        row.get::<i64>(99),
        Err(MorzeDbError::InvalidArgument(_))
    ));
    assert!(matches!(
        f64::from_sql("x", &SqlValue::Int(1)),
        Err(MorzeDbError::TypeMismatch {
            expected: "REAL",
            got: "INT",
            ..
        })
    ));
    assert!(matches!(
        Vec::<u8>::from_sql("b", &SqlValue::Text("x".to_string())),
        Err(MorzeDbError::TypeMismatch {
            expected: "BLOB",
            got: "TEXT",
            ..
        })
    ));
}

#[test]
fn error_retryable_classification_and_rpc_mapping() {
    let retryable = [
        MorzeDbError::StaleEpoch {
            latest_route_epoch: 5,
            owner_addr: "127.0.0.1:9001".to_string(),
        },
        MorzeDbError::NotOwner {
            owner_node_id: 2,
            owner_addr: "127.0.0.1:9002".to_string(),
        },
        MorzeDbError::LeaseLost("expired".to_string()),
        MorzeDbError::ShardSplitting("in progress".to_string()),
        MorzeDbError::Timeout("deadline".to_string()),
        MorzeDbError::Io(io::Error::new(io::ErrorKind::ConnectionReset, "reset")),
        MorzeDbError::Io(io::Error::new(io::ErrorKind::BrokenPipe, "pipe")),
    ];
    for err in &retryable {
        assert!(err.is_retryable(), "expected retryable: {err:?}");
    }

    let non_retryable = [
        MorzeDbError::TxExpired("expired".to_string()),
        MorzeDbError::Overloaded("busy".to_string()),
        MorzeDbError::InvalidArgument("bad".to_string()),
        MorzeDbError::SqlError {
            message: "syntax".to_string(),
        },
        MorzeDbError::NoRows,
        MorzeDbError::TooManyRows,
        MorzeDbError::NoRoute {
            group: "g".to_string(),
            key: vec![1],
        },
        MorzeDbError::Cluster("boom".to_string()),
    ];
    for err in &non_retryable {
        assert!(!err.is_retryable(), "expected non-retryable: {err:?}");
    }

    let mapped = MorzeDbError::from_rpc_error(RpcErrorPayload {
        code: ErrorCode::StaleEpoch,
        message: "stale".to_string(),
        latest_route_epoch: 42,
        owner_node_id: 3,
        owner_addr: "10.0.0.3:7000".to_string(),
    });
    assert!(matches!(
        mapped,
        MorzeDbError::StaleEpoch {
            latest_route_epoch: 42,
            ref owner_addr
        } if owner_addr == "10.0.0.3:7000"
    ));

    let overloaded = MorzeDbError::from_rpc_error(RpcErrorPayload {
        code: ErrorCode::Overloaded,
        message: "queue full".to_string(),
        latest_route_epoch: 0,
        owner_node_id: 0,
        owner_addr: String::new(),
    });
    assert!(matches!(overloaded, MorzeDbError::Overloaded(_)));
    assert!(!overloaded.is_retryable());
}
