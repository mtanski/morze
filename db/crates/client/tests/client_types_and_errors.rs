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
        MorzeDbError::Overloaded("busy".to_string()),
        MorzeDbError::Io(io::Error::new(io::ErrorKind::BrokenPipe, "pipe")),
    ];
    for err in &retryable {
        assert!(err.is_retryable(), "expected retryable: {err:?}");
    }

    let non_retryable = [
        MorzeDbError::TxExpired("expired".to_string()),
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
    assert!(overloaded.is_retryable());
}

#[test]
fn u32_i16_uuid16_to_sql_and_from_sql_roundtrip_and_errors() {
    let uuid: [u8; 16] = [1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16];
    let p = params![u32::MAX, -123_i16, uuid, &uuid];
    assert_eq!(p[0], SqlValue::Int(i64::from(u32::MAX)));
    assert_eq!(p[1], SqlValue::Int(-123));
    assert_eq!(p[2], SqlValue::Blob(uuid.to_vec()));
    assert_eq!(p[3], SqlValue::Blob(uuid.to_vec()));

    assert_eq!(u32::from_sql("c", &SqlValue::Int(i64::from(u32::MAX))).unwrap(), u32::MAX);
    assert!(matches!(
        u32::from_sql("c", &SqlValue::Int(-1)),
        Err(MorzeDbError::InvalidArgument(_))
    ));
    assert!(matches!(
        u32::from_sql("c", &SqlValue::Int(i64::from(u32::MAX) + 1)),
        Err(MorzeDbError::InvalidArgument(_))
    ));

    assert_eq!(i16::from_sql("c", &SqlValue::Int(-32768)).unwrap(), i16::MIN);
    assert_eq!(i16::from_sql("c", &SqlValue::Int(32767)).unwrap(), i16::MAX);
    assert!(matches!(
        i16::from_sql("c", &SqlValue::Int(40000)),
        Err(MorzeDbError::InvalidArgument(_))
    ));

    assert_eq!(<[u8; 16]>::from_sql("id", &SqlValue::Blob(uuid.to_vec())).unwrap(), uuid);
    assert!(matches!(
        <[u8; 16]>::from_sql("id", &SqlValue::Blob(vec![0; 15])),
        Err(MorzeDbError::InvalidArgument(_))
    ));
    assert!(matches!(
        <[u8; 16]>::from_sql("id", &SqlValue::Text("nope".to_string())),
        Err(MorzeDbError::TypeMismatch { expected: "BLOB", .. })
    ));
}

#[test]
fn unauthenticated_permission_denied_data_corruption_mapping() {
    for (code, expected) in [
        (ErrorCode::Unauthenticated, "unauthenticated"),
        (ErrorCode::PermissionDenied, "permission denied"),
        (ErrorCode::DataCorruption, "data corruption"),
    ] {
        let err = MorzeDbError::from_rpc_error(RpcErrorPayload {
            code,
            message: "detail".to_string(),
            latest_route_epoch: 0,
            owner_node_id: 0,
            owner_addr: String::new(),
        });
        assert!(!err.is_retryable(), "expected non-retryable for {code:?}");
        assert!(
            err.to_string().contains(expected),
            "expected '{expected}' in '{err}'"
        );
    }
}

#[test]
fn client_config_debug_redacts_auth_token() {
    let secret = b"super-secret-token-xyz";
    let cfg = morzedb_client::ClientConfig {
        anchor_addrs: vec!["127.0.0.1:9000".to_string()],
        auth_token: Some(secret.to_vec()),
        ..Default::default()
    };
    let rendered = format!("{cfg:?}");
    assert!(rendered.contains("<redacted>"), "got: {rendered}");
    assert!(!rendered.contains("super-secret-token-xyz"), "leaked secret: {rendered}");

    let cfg_none = morzedb_client::ClientConfig::default();
    let rendered_none = format!("{cfg_none:?}");
    assert!(rendered_none.contains("auth_token: None"), "got: {rendered_none}");
}

#[test]
fn connect_rejects_empty_anchor_addrs() {
    let cfg = morzedb_client::ClientConfig::new(Vec::<&str>::new());
    let err = morzedb_client::MorzeDb::connect(cfg)
        .err()
        .expect("empty anchor_addrs must fail");
    assert!(matches!(err, MorzeDbError::InvalidArgument(_)));
    assert!(err.to_string().contains("anchor_addrs"), "got: {err}");
}

#[test]
fn client_config_new_builder_sets_fields() {
    let cfg = morzedb_client::ClientConfig::new(["127.0.0.1:9000", "127.0.0.1:9001"])
        .with_request_timeout(std::time::Duration::from_secs(5))
        .with_max_retries(3)
        .with_auth_token(b"tok".to_vec());
    assert_eq!(cfg.anchor_addrs, vec!["127.0.0.1:9000", "127.0.0.1:9001"]);
    assert_eq!(cfg.request_timeout, std::time::Duration::from_secs(5));
    assert_eq!(cfg.max_retries, 3);
    assert_eq!(cfg.auth_token, Some(b"tok".to_vec()));
}

#[test]
fn i8_u8_u16_f32_to_sql_and_from_sql_roundtrip_and_errors() {
    let p = params![i8::MIN, u8::MAX, u16::MAX, 2.5_f32, "hi", &b"xy"[..]];
    assert_eq!(p[0], SqlValue::Int(i64::from(i8::MIN)));
    assert_eq!(p[1], SqlValue::Int(i64::from(u8::MAX)));
    assert_eq!(p[2], SqlValue::Int(i64::from(u16::MAX)));
    assert_eq!(p[3], SqlValue::Real(2.5_f64));
    assert_eq!(p[4], SqlValue::Text("hi".to_string()));
    assert_eq!(p[5], SqlValue::Blob(b"xy".to_vec()));

    assert_eq!(i8::from_sql("c", &SqlValue::Int(i64::from(i8::MIN))).unwrap(), i8::MIN);
    assert_eq!(i8::from_sql("c", &SqlValue::Int(i64::from(i8::MAX))).unwrap(), i8::MAX);
    assert!(matches!(
        i8::from_sql("c", &SqlValue::Int(128)),
        Err(MorzeDbError::InvalidArgument(_))
    ));
    assert!(matches!(
        i8::from_sql("c", &SqlValue::Text("nope".to_string())),
        Err(MorzeDbError::TypeMismatch { expected: "INT", .. })
    ));

    assert_eq!(u8::from_sql("c", &SqlValue::Int(0)).unwrap(), 0);
    assert_eq!(u8::from_sql("c", &SqlValue::Int(255)).unwrap(), 255);
    assert!(matches!(
        u8::from_sql("c", &SqlValue::Int(-1)),
        Err(MorzeDbError::InvalidArgument(_))
    ));
    assert!(matches!(
        u8::from_sql("c", &SqlValue::Int(256)),
        Err(MorzeDbError::InvalidArgument(_))
    ));

    assert_eq!(u16::from_sql("c", &SqlValue::Int(0)).unwrap(), 0);
    assert_eq!(u16::from_sql("c", &SqlValue::Int(65535)).unwrap(), 65535);
    assert!(matches!(
        u16::from_sql("c", &SqlValue::Int(-1)),
        Err(MorzeDbError::InvalidArgument(_))
    ));
    assert!(matches!(
        u16::from_sql("c", &SqlValue::Int(65536)),
        Err(MorzeDbError::InvalidArgument(_))
    ));

    assert_eq!(f32::from_sql("c", &SqlValue::Real(2.5)).unwrap(), 2.5_f32);
    assert!(matches!(
        f32::from_sql("c", &SqlValue::Int(1)),
        Err(MorzeDbError::TypeMismatch { expected: "REAL", .. })
    ));
}
