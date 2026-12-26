use capnp::message::Builder;

use super::{
    check_limit, finalize_message, open_message, read_batch_stmt, read_data, read_outbox_entry,
    read_savepoint_op, read_sql_params, read_text, try_vec_with_capacity, write_batch_stmt,
    write_outbox_entry, write_savepoint_op, write_sql_params, EncodeBudget,
};
use crate::morzedb_rpc_capnp::rpc_request;
use crate::{
    ProtoError, RequestEnvelope, RpcRequest, MAX_AUTH_TOKEN_BYTES, MAX_BATCH_STMTS, MAX_KEY_BYTES,
    MAX_OUTBOX_BATCH, MAX_PARAMS, MAX_SQL_BYTES, MAX_TEXT_FIELD_BYTES, PROTOCOL_VERSION,
};

pub fn encode_request(req: &RpcRequest) -> Result<Vec<u8>, ProtoError> {
    let mut msg = Builder::new_default();
    let mut root = msg.init_root::<rpc_request::Builder<'_>>();
    root.set_protocol_version(PROTOCOL_VERSION);
    root.set_deadline_ms(0);
    write_rpc_request(root, req)?;
    finalize_message(&msg)
}

pub fn encode_request_envelope(env: &RequestEnvelope) -> Result<Vec<u8>, ProtoError> {
    let mut msg = Builder::new_default();
    let mut root = msg.init_root::<rpc_request::Builder<'_>>();
    root.set_protocol_version(env.protocol_version);
    root.set_deadline_ms(env.deadline_ms);
    write_rpc_request(root, &env.request)?;
    finalize_message(&msg)
}

fn write_rpc_request(
    mut root: rpc_request::Builder<'_>,
    req: &RpcRequest,
) -> Result<(), ProtoError> {
    let mut budget = EncodeBudget::new();
    match req {
        RpcRequest::Hello {
            auth_token,
            tenant_id,
        } => {
            check_limit("hello.auth_token", auth_token.len(), MAX_AUTH_TOKEN_BYTES)?;
            check_limit("hello.tenant_id", tenant_id.len(), MAX_TEXT_FIELD_BYTES)?;
            budget.charge_bytes(auth_token.len())?;
            budget.charge_str(tenant_id)?;
            let mut b = root.init_hello();
            b.set_auth_token(auth_token.as_slice());
            b.set_tenant_id(tenant_id.as_str());
        }
        RpcRequest::Exec {
            shard_id,
            route_epoch,
            client_instance_id,
            request_id,
            sql,
            params,
        } => {
            check_limit("exec.sql", sql.len(), MAX_SQL_BYTES)?;
            check_limit("exec.params", params.len(), MAX_PARAMS)?;
            budget.charge_str(sql)?;
            budget.charge_list(params.len(), 24)?;
            let mut b = root.init_exec();
            b.set_shard_id(*shard_id);
            b.set_route_epoch(*route_epoch);
            b.set_client_instance_id(*client_instance_id);
            b.set_request_id(*request_id);
            b.set_sql(sql.as_str());
            write_sql_params(b.init_params(params.len() as u32), params, &mut budget)?;
        }
        RpcRequest::Query {
            shard_id,
            route_epoch,
            sql,
            params,
            limit,
            cursor,
        } => {
            check_limit("query.sql", sql.len(), MAX_SQL_BYTES)?;
            check_limit("query.params", params.len(), MAX_PARAMS)?;
            check_limit("query.cursor", cursor.len(), MAX_KEY_BYTES)?;
            budget.charge_str(sql)?;
            budget.charge_list(params.len(), 24)?;
            budget.charge_bytes(cursor.len())?;
            let mut b = root.init_query();
            b.set_shard_id(*shard_id);
            b.set_route_epoch(*route_epoch);
            b.set_sql(sql.as_str());
            b.set_limit(*limit);
            b.set_cursor(cursor.as_slice());
            write_sql_params(b.init_params(params.len() as u32), params, &mut budget)?;
        }
        RpcRequest::TxBegin {
            shard_id,
            route_epoch,
            ttl_ms,
        } => {
            let mut b = root.init_tx_begin();
            b.set_shard_id(*shard_id);
            b.set_route_epoch(*route_epoch);
            b.set_ttl_ms(*ttl_ms);
        }
        RpcRequest::TxStep {
            shard_id,
            tx_id,
            sql,
            params,
            savepoint_op,
        } => {
            check_limit("tx_step.sql", sql.len(), MAX_SQL_BYTES)?;
            check_limit("tx_step.params", params.len(), MAX_PARAMS)?;
            budget.charge_str(sql)?;
            budget.charge_list(params.len(), 24)?;
            let mut b = root.init_tx_step();
            b.set_shard_id(*shard_id);
            b.set_tx_id(*tx_id);
            b.set_sql(sql.as_str());
            write_savepoint_op(b.reborrow().init_savepoint_op(), savepoint_op, &mut budget)?;
            write_sql_params(b.init_params(params.len() as u32), params, &mut budget)?;
        }
        RpcRequest::TxCommit {
            shard_id,
            tx_id,
            client_instance_id,
            request_id,
        } => {
            let mut b = root.init_tx_commit();
            b.set_shard_id(*shard_id);
            b.set_tx_id(*tx_id);
            b.set_client_instance_id(*client_instance_id);
            b.set_request_id(*request_id);
        }
        RpcRequest::TxRollback { shard_id, tx_id } => {
            let mut b = root.init_tx_rollback();
            b.set_shard_id(*shard_id);
            b.set_tx_id(*tx_id);
        }
        RpcRequest::Ddl {
            group_name,
            ddl_sql,
            client_instance_id,
            request_id,
        } => {
            check_limit("ddl.group_name", group_name.len(), MAX_TEXT_FIELD_BYTES)?;
            check_limit("ddl.ddl_sql", ddl_sql.len(), MAX_SQL_BYTES)?;
            budget.charge_str(group_name)?;
            budget.charge_str(ddl_sql)?;
            let mut b = root.init_ddl();
            b.set_group_name(group_name.as_str());
            b.set_ddl_sql(ddl_sql.as_str());
            b.set_client_instance_id(*client_instance_id);
            b.set_request_id(*request_id);
        }
        RpcRequest::Split {
            shard_id,
            split_key,
            client_instance_id,
            request_id,
        } => {
            check_limit("split.split_key", split_key.len(), MAX_KEY_BYTES)?;
            budget.charge_bytes(split_key.len())?;
            let mut b = root.init_split();
            b.set_shard_id(*shard_id);
            b.set_split_key(split_key.as_slice());
            b.set_client_instance_id(*client_instance_id);
            b.set_request_id(*request_id);
        }
        RpcRequest::Compact {
            shard_id,
            cf_id,
            force_rewrite_clamped,
            major,
        } => {
            let mut b = root.init_compact();
            b.set_shard_id(*shard_id);
            match cf_id {
                Some(id) => {
                    b.set_has_cf_id(true);
                    b.set_cf_id(*id);
                }
                None => {
                    b.set_has_cf_id(false);
                    b.set_cf_id(0);
                }
            }
            b.set_force_rewrite_clamped(*force_rewrite_clamped);
            b.set_major(*major);
        }
        RpcRequest::ScanRange {
            shard_id,
            route_epoch,
            cf_id,
            low_key,
            high_key,
            limit,
        } => {
            check_limit("scan_range.low_key", low_key.len(), MAX_KEY_BYTES)?;
            check_limit("scan_range.high_key", high_key.len(), MAX_KEY_BYTES)?;
            budget.charge_bytes(low_key.len())?;
            budget.charge_bytes(high_key.len())?;
            let mut b = root.init_scan_range();
            b.set_shard_id(*shard_id);
            b.set_route_epoch(*route_epoch);
            b.set_cf_id(*cf_id);
            b.set_low_key(low_key.as_slice());
            b.set_high_key(high_key.as_slice());
            b.set_limit(*limit);
        }
        RpcRequest::SkipScanPrefixes {
            shard_id,
            route_epoch,
            cf_id,
            prefix_len,
            start_key,
            limit,
        } => {
            check_limit("skip_scan.start_key", start_key.len(), MAX_KEY_BYTES)?;
            budget.charge_bytes(start_key.len())?;
            let mut b = root.init_skip_scan_prefixes();
            b.set_shard_id(*shard_id);
            b.set_route_epoch(*route_epoch);
            b.set_cf_id(*cf_id);
            b.set_prefix_len(*prefix_len);
            b.set_start_key(start_key.as_slice());
            b.set_limit(*limit);
        }
        RpcRequest::OutboxApply {
            target_shard_id,
            source_shard_id,
            entries,
        } => {
            check_limit("outbox.entries", entries.len(), MAX_OUTBOX_BATCH)?;
            budget.charge_list(entries.len(), 32)?;
            let mut b = root.init_outbox_apply();
            b.set_target_shard_id(*target_shard_id);
            b.set_source_shard_id(*source_shard_id);
            let mut list = b.init_entries(entries.len() as u32);
            for (i, entry) in entries.iter().enumerate() {
                write_outbox_entry(list.reborrow().get(i as u32), entry, &mut budget)?;
            }
        }
        RpcRequest::TempPin {
            target_hash,
            ttl_ms,
            client_instance_id,
            request_id,
        } => {
            check_limit("temp_pin.target_hash", target_hash.len(), MAX_KEY_BYTES)?;
            budget.charge_bytes(target_hash.len())?;
            let mut b = root.init_temp_pin();
            b.set_target_hash(target_hash.as_slice());
            b.set_ttl_ms(*ttl_ms);
            b.set_client_instance_id(*client_instance_id);
            b.set_request_id(*request_id);
        }
        RpcRequest::SyncRoutes {
            since_route_epoch,
            after_shard_id,
            limit,
        } => {
            let mut b = root.init_sync_routes();
            b.set_since_route_epoch(*since_route_epoch);
            b.set_after_shard_id(*after_shard_id);
            b.set_limit(*limit);
        }
        RpcRequest::Health => {
            root.set_health(());
        }
        RpcRequest::ExecBatch {
            shard_id,
            route_epoch,
            client_instance_id,
            request_id,
            statements,
        } => {
            check_limit("exec_batch.statements", statements.len(), MAX_BATCH_STMTS)?;
            budget.charge_list(statements.len(), 16)?;
            let mut b = root.init_exec_batch();
            b.set_shard_id(*shard_id);
            b.set_route_epoch(*route_epoch);
            b.set_client_instance_id(*client_instance_id);
            b.set_request_id(*request_id);
            let mut list = b.init_statements(statements.len() as u32);
            for (i, stmt) in statements.iter().enumerate() {
                write_batch_stmt(list.reborrow().get(i as u32), stmt, &mut budget)?;
            }
        }
        RpcRequest::QueryOutbox { shard_id, limit } => {
            let mut b = root.init_query_outbox();
            b.set_shard_id(*shard_id);
            b.set_limit(*limit);
        }
        RpcRequest::Drain { timeout_ms } => {
            let mut b = root.init_drain();
            b.set_timeout_ms(*timeout_ms);
        }
    }
    Ok(())
}

pub fn decode_request(bytes: &[u8]) -> Result<RpcRequest, ProtoError> {
    Ok(decode_request_envelope(bytes)?.request)
}

pub fn decode_request_envelope(bytes: &[u8]) -> Result<RequestEnvelope, ProtoError> {
    let reader = open_message(bytes)?;
    let root = reader.get_root::<rpc_request::Reader<'_>>()?;
    let protocol_version = root.get_protocol_version();
    if protocol_version != PROTOCOL_VERSION {
        return Err(ProtoError::InvalidEncoding(format!(
            "unsupported protocol_version {protocol_version} (expected {PROTOCOL_VERSION})"
        )));
    }
    let deadline_ms = root.get_deadline_ms();
    let request = read_rpc_request(root)?;
    Ok(RequestEnvelope {
        protocol_version,
        deadline_ms,
        request,
    })
}

fn read_rpc_request(root: rpc_request::Reader<'_>) -> Result<RpcRequest, ProtoError> {
    match root.which()? {
        rpc_request::Hello(r) => {
            let r = r?;
            Ok(RpcRequest::Hello {
                auth_token: read_data("hello.auth_token", r.get_auth_token(), MAX_AUTH_TOKEN_BYTES)?,
                tenant_id: read_text("hello.tenant_id", r.get_tenant_id(), MAX_TEXT_FIELD_BYTES)?,
            })
        }
        rpc_request::Exec(r) => {
            let r = r?;
            Ok(RpcRequest::Exec {
                shard_id: r.get_shard_id(),
                route_epoch: r.get_route_epoch(),
                client_instance_id: r.get_client_instance_id(),
                request_id: r.get_request_id(),
                sql: read_text("exec.sql", r.get_sql(), MAX_SQL_BYTES)?,
                params: read_sql_params(r.get_params()?)?,
            })
        }
        rpc_request::Query(r) => {
            let r = r?;
            Ok(RpcRequest::Query {
                shard_id: r.get_shard_id(),
                route_epoch: r.get_route_epoch(),
                sql: read_text("query.sql", r.get_sql(), MAX_SQL_BYTES)?,
                params: read_sql_params(r.get_params()?)?,
                limit: r.get_limit(),
                cursor: read_data("query.cursor", r.get_cursor(), MAX_KEY_BYTES)?,
            })
        }
        rpc_request::TxBegin(r) => {
            let r = r?;
            Ok(RpcRequest::TxBegin {
                shard_id: r.get_shard_id(),
                route_epoch: r.get_route_epoch(),
                ttl_ms: r.get_ttl_ms(),
            })
        }
        rpc_request::TxStep(r) => {
            let r = r?;
            Ok(RpcRequest::TxStep {
                shard_id: r.get_shard_id(),
                tx_id: r.get_tx_id(),
                sql: read_text("tx_step.sql", r.get_sql(), MAX_SQL_BYTES)?,
                params: read_sql_params(r.get_params()?)?,
                savepoint_op: read_savepoint_op(r.get_savepoint_op()?)?,
            })
        }
        rpc_request::TxCommit(r) => {
            let r = r?;
            Ok(RpcRequest::TxCommit {
                shard_id: r.get_shard_id(),
                tx_id: r.get_tx_id(),
                client_instance_id: r.get_client_instance_id(),
                request_id: r.get_request_id(),
            })
        }
        rpc_request::TxRollback(r) => {
            let r = r?;
            Ok(RpcRequest::TxRollback {
                shard_id: r.get_shard_id(),
                tx_id: r.get_tx_id(),
            })
        }
        rpc_request::Ddl(r) => {
            let r = r?;
            Ok(RpcRequest::Ddl {
                group_name: read_text("ddl.group_name", r.get_group_name(), MAX_TEXT_FIELD_BYTES)?,
                ddl_sql: read_text("ddl.ddl_sql", r.get_ddl_sql(), MAX_SQL_BYTES)?,
                client_instance_id: r.get_client_instance_id(),
                request_id: r.get_request_id(),
            })
        }
        rpc_request::Split(r) => {
            let r = r?;
            Ok(RpcRequest::Split {
                shard_id: r.get_shard_id(),
                split_key: read_data("split.split_key", r.get_split_key(), MAX_KEY_BYTES)?,
                client_instance_id: r.get_client_instance_id(),
                request_id: r.get_request_id(),
            })
        }
        rpc_request::Compact(r) => {
            let r = r?;
            let cf_id = if r.get_has_cf_id() {
                Some(r.get_cf_id())
            } else {
                None
            };
            Ok(RpcRequest::Compact {
                shard_id: r.get_shard_id(),
                cf_id,
                force_rewrite_clamped: r.get_force_rewrite_clamped(),
                major: r.get_major(),
            })
        }
        rpc_request::ScanRange(r) => {
            let r = r?;
            Ok(RpcRequest::ScanRange {
                shard_id: r.get_shard_id(),
                route_epoch: r.get_route_epoch(),
                cf_id: r.get_cf_id(),
                low_key: read_data("scan_range.low_key", r.get_low_key(), MAX_KEY_BYTES)?,
                high_key: read_data("scan_range.high_key", r.get_high_key(), MAX_KEY_BYTES)?,
                limit: r.get_limit(),
            })
        }
        rpc_request::SkipScanPrefixes(r) => {
            let r = r?;
            Ok(RpcRequest::SkipScanPrefixes {
                shard_id: r.get_shard_id(),
                route_epoch: r.get_route_epoch(),
                cf_id: r.get_cf_id(),
                prefix_len: r.get_prefix_len(),
                start_key: read_data("skip_scan.start_key", r.get_start_key(), MAX_KEY_BYTES)?,
                limit: r.get_limit(),
            })
        }
        rpc_request::OutboxApply(r) => {
            let r = r?;
            let list = r.get_entries()?;
            let mut entries =
                try_vec_with_capacity("outbox.entries", list.len() as usize, MAX_OUTBOX_BATCH)?;
            for i in 0..list.len() {
                entries.push(read_outbox_entry(list.get(i))?);
            }
            Ok(RpcRequest::OutboxApply {
                target_shard_id: r.get_target_shard_id(),
                source_shard_id: r.get_source_shard_id(),
                entries,
            })
        }
        rpc_request::TempPin(r) => {
            let r = r?;
            Ok(RpcRequest::TempPin {
                target_hash: read_data(
                    "temp_pin.target_hash",
                    r.get_target_hash(),
                    MAX_KEY_BYTES,
                )?,
                ttl_ms: r.get_ttl_ms(),
                client_instance_id: r.get_client_instance_id(),
                request_id: r.get_request_id(),
            })
        }
        rpc_request::SyncRoutes(r) => {
            let r = r?;
            Ok(RpcRequest::SyncRoutes {
                since_route_epoch: r.get_since_route_epoch(),
                after_shard_id: r.get_after_shard_id(),
                limit: r.get_limit(),
            })
        }
        rpc_request::Health(()) => Ok(RpcRequest::Health),
        rpc_request::ExecBatch(r) => {
            let r = r?;
            let list = r.get_statements()?;
            let mut statements = try_vec_with_capacity(
                "exec_batch.statements",
                list.len() as usize,
                MAX_BATCH_STMTS,
            )?;
            for i in 0..list.len() {
                statements.push(read_batch_stmt(list.get(i))?);
            }
            Ok(RpcRequest::ExecBatch {
                shard_id: r.get_shard_id(),
                route_epoch: r.get_route_epoch(),
                client_instance_id: r.get_client_instance_id(),
                request_id: r.get_request_id(),
                statements,
            })
        }
        rpc_request::QueryOutbox(r) => {
            let r = r?;
            Ok(RpcRequest::QueryOutbox {
                shard_id: r.get_shard_id(),
                limit: r.get_limit(),
            })
        }
        rpc_request::Drain(r) => {
            let r = r?;
            Ok(RpcRequest::Drain {
                timeout_ms: r.get_timeout_ms(),
            })
        }
    }
}
