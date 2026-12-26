use capnp::message::Builder;

use super::{
    check_limit, decode_error_code, encode_error_code, finalize_message, open_message,
    read_batch_stmt_result, read_columns, read_data, read_outbox_watermark, read_route_info,
    read_sql_rows, read_table_group_info, read_text, try_vec_with_capacity,
    write_batch_stmt_result, write_columns, write_outbox_watermark, write_route_info,
    write_sql_rows, write_table_group_info, EncodeBudget,
};
use crate::morzedb_rpc_capnp::rpc_response;
use crate::{
    KvPair, ProtoError, RpcErrorPayload, RpcResponse, MAX_BATCH_STMTS, MAX_COLUMNS, MAX_KEY_BYTES,
    MAX_PREFIXES_PER_SKIP_SCAN, MAX_ROUTES_PER_PAGE, MAX_ROWS_PER_PAGE, MAX_TABLE_GROUPS,
    MAX_TEXT_FIELD_BYTES, MAX_VAL_BYTES, MAX_WATERMARKS,
};

pub fn encode_response(resp: &RpcResponse) -> Result<Vec<u8>, ProtoError> {
    let mut msg = Builder::new_default();
    let mut root = msg.init_root::<rpc_response::Builder<'_>>();
    let mut budget = EncodeBudget::new();
    match resp {
        RpcResponse::Error(err) => {
            check_limit("error.message", err.message.len(), MAX_TEXT_FIELD_BYTES)?;
            check_limit(
                "error.owner_addr",
                err.owner_addr.len(),
                MAX_TEXT_FIELD_BYTES,
            )?;
            budget.charge_str(&err.message)?;
            budget.charge_str(&err.owner_addr)?;
            let mut b = root.init_error();
            b.set_code(encode_error_code(err.code));
            b.set_message(err.message.as_str());
            b.set_latest_route_epoch(err.latest_route_epoch);
            b.set_owner_node_id(err.owner_node_id);
            b.set_owner_addr(err.owner_addr.as_str());
        }
        RpcResponse::Hello {
            authenticated,
            capabilities,
            expires_at_ms,
        } => {
            let mut b = root.init_hello();
            b.set_authenticated(*authenticated);
            b.set_capabilities(*capabilities);
            b.set_expires_at_ms(*expires_at_ms);
        }
        RpcResponse::Exec {
            rows_affected,
            last_insert_rowid,
        } => {
            let mut b = root.init_exec();
            b.set_rows_affected(*rows_affected);
            b.set_last_insert_rowid(*last_insert_rowid);
        }
        RpcResponse::Query {
            columns,
            rows,
            next_cursor,
            has_more,
        } => {
            check_limit("query.columns", columns.len(), MAX_COLUMNS)?;
            check_limit("query.rows", rows.len(), MAX_ROWS_PER_PAGE)?;
            check_limit("query.next_cursor", next_cursor.len(), MAX_KEY_BYTES)?;
            budget.charge_bytes(next_cursor.len())?;
            budget.charge_list(columns.len(), 8)?;
            budget.charge_list(rows.len(), 8)?;
            let mut b = root.init_query();
            b.set_next_cursor(next_cursor.as_slice());
            b.set_has_more(*has_more);
            write_columns(
                b.reborrow().init_columns(columns.len() as u32),
                columns,
                &mut budget,
            )?;
            write_sql_rows(b.init_rows(rows.len() as u32), rows, &mut budget)?;
        }
        RpcResponse::TxBegin {
            tx_id,
            expires_at_ms,
        } => {
            let mut b = root.init_tx_begin();
            b.set_tx_id(*tx_id);
            b.set_expires_at_ms(*expires_at_ms);
        }
        RpcResponse::TxStep {
            rows_affected,
            columns,
            rows,
        } => {
            check_limit("tx_step.columns", columns.len(), MAX_COLUMNS)?;
            check_limit("tx_step.rows", rows.len(), MAX_ROWS_PER_PAGE)?;
            budget.charge_list(columns.len(), 8)?;
            budget.charge_list(rows.len(), 8)?;
            let mut b = root.init_tx_step();
            b.set_rows_affected(*rows_affected);
            write_columns(
                b.reborrow().init_columns(columns.len() as u32),
                columns,
                &mut budget,
            )?;
            write_sql_rows(b.init_rows(rows.len() as u32), rows, &mut budget)?;
        }
        RpcResponse::TxCommit { committed_seq } => {
            let mut b = root.init_tx_commit();
            b.set_committed_seq(*committed_seq);
        }
        RpcResponse::TxRollback => {
            root.set_tx_rollback(());
        }
        RpcResponse::Ddl { schema_version } => {
            let mut b = root.init_ddl();
            b.set_schema_version(*schema_version);
        }
        RpcResponse::Split {
            left_shard_id,
            right_shard_id,
            route_epoch,
        } => {
            let mut b = root.init_split();
            b.set_left_shard_id(*left_shard_id);
            b.set_right_shard_id(*right_shard_id);
            b.set_route_epoch(*route_epoch);
        }
        RpcResponse::Compact {
            files_compacted,
            bytes_rewritten,
        } => {
            let mut b = root.init_compact();
            b.set_files_compacted(*files_compacted);
            b.set_bytes_rewritten(*bytes_rewritten);
        }
        RpcResponse::ScanRange { pairs, has_more } => {
            check_limit("scan_range.pairs", pairs.len(), MAX_ROWS_PER_PAGE)?;
            budget.charge_list(pairs.len(), 16)?;
            let mut b = root.init_scan_range();
            b.set_has_more(*has_more);
            let mut list = b.init_pairs(pairs.len() as u32);
            for (i, pair) in pairs.iter().enumerate() {
                check_limit("kv.key", pair.key.len(), MAX_KEY_BYTES)?;
                check_limit("kv.val", pair.val.len(), MAX_VAL_BYTES)?;
                budget.charge_bytes(pair.key.len())?;
                budget.charge_bytes(pair.val.len())?;
                let mut p = list.reborrow().get(i as u32);
                p.set_key(pair.key.as_slice());
                p.set_val(pair.val.as_slice());
            }
        }
        RpcResponse::SkipScanPrefixes { prefixes, has_more } => {
            check_limit(
                "skip_scan.prefixes",
                prefixes.len(),
                MAX_PREFIXES_PER_SKIP_SCAN,
            )?;
            budget.charge_list(prefixes.len(), 8)?;
            let mut b = root.init_skip_scan_prefixes();
            b.set_has_more(*has_more);
            let mut list = b.init_prefixes(prefixes.len() as u32);
            for (i, prefix) in prefixes.iter().enumerate() {
                check_limit("skip_scan.prefix", prefix.len(), MAX_KEY_BYTES)?;
                budget.charge_bytes(prefix.len())?;
                list.set(i as u32, prefix.as_slice());
            }
        }
        RpcResponse::OutboxApply {
            applied_count,
            last_seq,
        } => {
            let mut b = root.init_outbox_apply();
            b.set_applied_count(*applied_count);
            b.set_last_seq(*last_seq);
        }
        RpcResponse::TempPin { expires_at_ms } => {
            let mut b = root.init_temp_pin();
            b.set_expires_at_ms(*expires_at_ms);
        }
        RpcResponse::SyncRoutes {
            routes,
            latest_route_epoch,
            next_route_epoch,
            next_after_shard_id,
            has_more,
            table_groups,
        } => {
            check_limit("sync_routes.routes", routes.len(), MAX_ROUTES_PER_PAGE)?;
            check_limit(
                "sync_routes.table_groups",
                table_groups.len(),
                MAX_TABLE_GROUPS,
            )?;
            budget.charge_list(routes.len(), 80)?;
            budget.charge_list(table_groups.len(), 40)?;
            let mut b = root.init_sync_routes();
            b.set_latest_route_epoch(*latest_route_epoch);
            b.set_next_route_epoch(*next_route_epoch);
            b.set_next_after_shard_id(*next_after_shard_id);
            b.set_has_more(*has_more);
            {
                let mut list = b.reborrow().init_routes(routes.len() as u32);
                for (i, info) in routes.iter().enumerate() {
                    write_route_info(list.reborrow().get(i as u32), info, &mut budget)?;
                }
            }
            let mut tg_list = b.init_table_groups(table_groups.len() as u32);
            for (i, tg) in table_groups.iter().enumerate() {
                write_table_group_info(tg_list.reborrow().get(i as u32), tg, &mut budget)?;
            }
        }
        RpcResponse::Health {
            node_id,
            shard_count,
            uptime_ms,
            status,
        } => {
            check_limit("health.status", status.len(), MAX_TEXT_FIELD_BYTES)?;
            budget.charge_str(status)?;
            let mut b = root.init_health();
            b.set_node_id(*node_id);
            b.set_shard_count(*shard_count);
            b.set_uptime_ms(*uptime_ms);
            b.set_status(status.as_str());
        }
        RpcResponse::ExecBatch { results, tx_seq } => {
            check_limit("exec_batch.results", results.len(), MAX_BATCH_STMTS)?;
            budget.charge_list(results.len(), 16)?;
            let mut b = root.init_exec_batch();
            b.set_tx_seq(*tx_seq);
            let mut list = b.init_results(results.len() as u32);
            for (i, res) in results.iter().enumerate() {
                write_batch_stmt_result(list.reborrow().get(i as u32), res);
            }
        }
        RpcResponse::QueryOutbox {
            pending_count,
            max_outbox_seq,
            watermarks,
        } => {
            check_limit("query_outbox.watermarks", watermarks.len(), MAX_WATERMARKS)?;
            budget.charge_list(watermarks.len(), 16)?;
            let mut b = root.init_query_outbox();
            b.set_pending_count(*pending_count);
            b.set_max_outbox_seq(*max_outbox_seq);
            let mut list = b.init_watermarks(watermarks.len() as u32);
            for (i, wm) in watermarks.iter().enumerate() {
                write_outbox_watermark(list.reborrow().get(i as u32), wm);
            }
        }
        RpcResponse::Drain { drained_shards, ok } => {
            let mut b = root.init_drain();
            b.set_drained_shards(*drained_shards);
            b.set_ok(*ok);
        }
    }
    finalize_message(&msg)
}

pub fn decode_response(bytes: &[u8]) -> Result<RpcResponse, ProtoError> {
    let reader = open_message(bytes)?;
    let root = reader.get_root::<rpc_response::Reader<'_>>()?;
    match root.which()? {
        rpc_response::Error(r) => {
            let r = r?;
            Ok(RpcResponse::Error(RpcErrorPayload {
                code: decode_error_code(r.get_code()?),
                message: read_text("error.message", r.get_message(), MAX_TEXT_FIELD_BYTES)?,
                latest_route_epoch: r.get_latest_route_epoch(),
                owner_node_id: r.get_owner_node_id(),
                owner_addr: read_text(
                    "error.owner_addr",
                    r.get_owner_addr(),
                    MAX_TEXT_FIELD_BYTES,
                )?,
            }))
        }
        rpc_response::Hello(r) => {
            let r = r?;
            Ok(RpcResponse::Hello {
                authenticated: r.get_authenticated(),
                capabilities: r.get_capabilities(),
                expires_at_ms: r.get_expires_at_ms(),
            })
        }
        rpc_response::Exec(r) => {
            let r = r?;
            Ok(RpcResponse::Exec {
                rows_affected: r.get_rows_affected(),
                last_insert_rowid: r.get_last_insert_rowid(),
            })
        }
        rpc_response::Query(r) => {
            let r = r?;
            Ok(RpcResponse::Query {
                columns: read_columns(r.get_columns()?)?,
                rows: read_sql_rows(r.get_rows()?)?,
                next_cursor: read_data("query.next_cursor", r.get_next_cursor(), MAX_KEY_BYTES)?,
                has_more: r.get_has_more(),
            })
        }
        rpc_response::TxBegin(r) => {
            let r = r?;
            Ok(RpcResponse::TxBegin {
                tx_id: r.get_tx_id(),
                expires_at_ms: r.get_expires_at_ms(),
            })
        }
        rpc_response::TxStep(r) => {
            let r = r?;
            Ok(RpcResponse::TxStep {
                rows_affected: r.get_rows_affected(),
                columns: read_columns(r.get_columns()?)?,
                rows: read_sql_rows(r.get_rows()?)?,
            })
        }
        rpc_response::TxCommit(r) => {
            let r = r?;
            Ok(RpcResponse::TxCommit {
                committed_seq: r.get_committed_seq(),
            })
        }
        rpc_response::TxRollback(()) => Ok(RpcResponse::TxRollback),
        rpc_response::Ddl(r) => {
            let r = r?;
            Ok(RpcResponse::Ddl {
                schema_version: r.get_schema_version(),
            })
        }
        rpc_response::Split(r) => {
            let r = r?;
            Ok(RpcResponse::Split {
                left_shard_id: r.get_left_shard_id(),
                right_shard_id: r.get_right_shard_id(),
                route_epoch: r.get_route_epoch(),
            })
        }
        rpc_response::Compact(r) => {
            let r = r?;
            Ok(RpcResponse::Compact {
                files_compacted: r.get_files_compacted(),
                bytes_rewritten: r.get_bytes_rewritten(),
            })
        }
        rpc_response::ScanRange(r) => {
            let r = r?;
            let list = r.get_pairs()?;
            let mut pairs =
                try_vec_with_capacity("scan_range.pairs", list.len() as usize, MAX_ROWS_PER_PAGE)?;
            for i in 0..list.len() {
                let p = list.get(i);
                pairs.push(KvPair {
                    key: read_data("kv.key", p.get_key(), MAX_KEY_BYTES)?,
                    val: read_data("kv.val", p.get_val(), MAX_VAL_BYTES)?,
                });
            }
            Ok(RpcResponse::ScanRange {
                pairs,
                has_more: r.get_has_more(),
            })
        }
        rpc_response::SkipScanPrefixes(r) => {
            let r = r?;
            let list = r.get_prefixes()?;
            let mut prefixes = try_vec_with_capacity(
                "skip_scan.prefixes",
                list.len() as usize,
                MAX_PREFIXES_PER_SKIP_SCAN,
            )?;
            for i in 0..list.len() {
                prefixes.push(read_data("skip_scan.prefix", list.get(i), MAX_KEY_BYTES)?);
            }
            Ok(RpcResponse::SkipScanPrefixes {
                prefixes,
                has_more: r.get_has_more(),
            })
        }
        rpc_response::OutboxApply(r) => {
            let r = r?;
            Ok(RpcResponse::OutboxApply {
                applied_count: r.get_applied_count(),
                last_seq: r.get_last_seq(),
            })
        }
        rpc_response::TempPin(r) => {
            let r = r?;
            Ok(RpcResponse::TempPin {
                expires_at_ms: r.get_expires_at_ms(),
            })
        }
        rpc_response::SyncRoutes(r) => {
            let r = r?;
            let list = r.get_routes()?;
            let mut routes = try_vec_with_capacity(
                "sync_routes.routes",
                list.len() as usize,
                MAX_ROUTES_PER_PAGE,
            )?;
            for i in 0..list.len() {
                routes.push(read_route_info(list.get(i))?);
            }
            let tg_list = r.get_table_groups()?;
            let mut table_groups = try_vec_with_capacity(
                "sync_routes.table_groups",
                tg_list.len() as usize,
                MAX_TABLE_GROUPS,
            )?;
            for i in 0..tg_list.len() {
                table_groups.push(read_table_group_info(tg_list.get(i))?);
            }
            Ok(RpcResponse::SyncRoutes {
                routes,
                latest_route_epoch: r.get_latest_route_epoch(),
                next_route_epoch: r.get_next_route_epoch(),
                next_after_shard_id: r.get_next_after_shard_id(),
                has_more: r.get_has_more(),
                table_groups,
            })
        }
        rpc_response::Health(r) => {
            let r = r?;
            Ok(RpcResponse::Health {
                node_id: r.get_node_id(),
                shard_count: r.get_shard_count(),
                uptime_ms: r.get_uptime_ms(),
                status: read_text("health.status", r.get_status(), MAX_TEXT_FIELD_BYTES)?,
            })
        }
        rpc_response::ExecBatch(r) => {
            let r = r?;
            let list = r.get_results()?;
            let mut results = try_vec_with_capacity(
                "exec_batch.results",
                list.len() as usize,
                MAX_BATCH_STMTS,
            )?;
            for i in 0..list.len() {
                results.push(read_batch_stmt_result(list.get(i)));
            }
            Ok(RpcResponse::ExecBatch {
                results,
                tx_seq: r.get_tx_seq(),
            })
        }
        rpc_response::QueryOutbox(r) => {
            let r = r?;
            let list = r.get_watermarks()?;
            let mut watermarks = try_vec_with_capacity(
                "query_outbox.watermarks",
                list.len() as usize,
                MAX_WATERMARKS,
            )?;
            for i in 0..list.len() {
                watermarks.push(read_outbox_watermark(list.get(i)));
            }
            Ok(RpcResponse::QueryOutbox {
                pending_count: r.get_pending_count(),
                max_outbox_seq: r.get_max_outbox_seq(),
                watermarks,
            })
        }
        rpc_response::Drain(r) => {
            let r = r?;
            Ok(RpcResponse::Drain {
                drained_shards: r.get_drained_shards(),
                ok: r.get_ok(),
            })
        }
    }
}
