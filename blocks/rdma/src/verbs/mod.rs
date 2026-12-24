//! Dynamic `libibverbs.so.1` backend supporting InfiniBand, HW RoCEv2, and SoftRoCE (`rdma_rxe`).
//!
//! Built without requiring `libibverbs-dev` headers by loading `libibverbs.so.1` at
//! runtime via `libloading` and defining ABI-compatible `#[repr(C)]` structures for
//! `rdma-core` 61.0 on x86_64.
//!
//! Note: in `rdma-core` 61.0, `ibv_post_send`, `ibv_post_recv`, `ibv_poll_cq`, and
//! `ibv_req_notify_cq` are inline wrappers around function pointers in
//! `ibv_context.ops`. This module invokes those pointers directly.

mod ctx;
mod qp_cq;
#[cfg(test)]
mod tests;

use std::collections::{HashMap, VecDeque};
use std::ffi::CStr;
use std::os::raw::{c_char, c_int, c_void};
use std::os::unix::io::RawFd;

use libloading::Library;

use crate::wire::{RdmaDesc, RdmaEndpointInfo};
use crate::{
    CqHandle, MrHandle, MrInfo, QpHandle, QpInitConfig, RdmaBackend, RdmaCapabilities, RdmaError,
    WorkCompletion,
};

pub(crate) const LIBIBVERBS_SONAME: &str = "libibverbs.so.1";
pub(crate) const ERRNO_EAGAIN: i32 = 11;
pub(crate) const ERRNO_EBUSY: i32 = 16;

pub(crate) const IBV_QPT_RC: c_int = 2;

pub(crate) const IBV_QPS_INIT: c_int = 1;
pub(crate) const IBV_QPS_RTR: c_int = 2;
pub(crate) const IBV_QPS_RTS: c_int = 3;

pub(crate) const IBV_QP_STATE: c_int = 1 << 0;
pub(crate) const IBV_QP_ACCESS_FLAGS: c_int = 1 << 3;
pub(crate) const IBV_QP_PKEY_INDEX: c_int = 1 << 4;
pub(crate) const IBV_QP_PORT: c_int = 1 << 5;
pub(crate) const IBV_QP_AV: c_int = 1 << 7;
pub(crate) const IBV_QP_PATH_MTU: c_int = 1 << 8;
pub(crate) const IBV_QP_TIMEOUT: c_int = 1 << 9;
pub(crate) const IBV_QP_RETRY_CNT: c_int = 1 << 10;
pub(crate) const IBV_QP_RNR_RETRY: c_int = 1 << 11;
pub(crate) const IBV_QP_RQ_PSN: c_int = 1 << 12;
pub(crate) const IBV_QP_MAX_QP_RD_ATOMIC: c_int = 1 << 13;
pub(crate) const IBV_QP_MIN_RNR_TIMER: c_int = 1 << 15;
pub(crate) const IBV_QP_SQ_PSN: c_int = 1 << 16;
pub(crate) const IBV_QP_MAX_DEST_RD_ATOMIC: c_int = 1 << 17;
pub(crate) const IBV_QP_DEST_QPN: c_int = 1 << 20;

pub(crate) const IBV_WR_RDMA_WRITE: c_int = 0;
pub(crate) const IBV_WR_RDMA_READ: c_int = 4;
pub(crate) const IBV_SEND_SIGNALED: u32 = 1 << 1;

const IBV_MTU_256: c_int = 1;
const IBV_MTU_512: c_int = 2;
const IBV_MTU_1024: c_int = 3;
const IBV_MTU_2048: c_int = 4;
const IBV_MTU_4096: c_int = 5;

pub(crate) fn mtu_to_enum(mtu: u32) -> c_int {
    match mtu {
        0..=256 => IBV_MTU_256,
        257..=512 => IBV_MTU_512,
        513..=1024 => IBV_MTU_1024,
        1025..=2048 => IBV_MTU_2048,
        _ => IBV_MTU_4096,
    }
}

pub(crate) fn enum_to_mtu(val: c_int) -> u32 {
    match val {
        IBV_MTU_256 => 256,
        IBV_MTU_512 => 512,
        IBV_MTU_1024 => 1024,
        IBV_MTU_2048 => 2048,
        IBV_MTU_4096 => 4096,
        _ => 1024,
    }
}

#[repr(C)]
pub struct IbvDevice {
    _private: [u8; 0],
}

#[repr(C)]
pub struct IbvPd {
    _private: [u8; 0],
}

#[repr(C)]
pub struct IbvSrq {
    _private: [u8; 0],
}

#[repr(C)]
pub struct IbvCompChannel {
    pub context: *mut IbvContext,
    pub fd: c_int,
    pub refcnt: c_int,
}

#[repr(C)]
pub struct IbvMr {
    pub context: *mut IbvContext,
    pub pd: *mut IbvPd,
    pub addr: *mut c_void,
    pub length: usize,
    pub handle: u32,
    pub lkey: u32,
    pub rkey: u32,
}

#[repr(C)]
pub struct IbvCq {
    pub context: *mut IbvContext,
    pub channel: *mut IbvCompChannel,
    pub cq_context: *mut c_void,
    pub handle: u32,
    pub cqe: c_int,
}

#[repr(C)]
pub struct IbvQp {
    pub context: *mut IbvContext,
    pub qp_context: *mut c_void,
    pub pd: *mut IbvPd,
    pub send_cq: *mut IbvCq,
    pub recv_cq: *mut IbvCq,
    pub srq: *mut IbvSrq,
    pub handle: u32,
    pub qp_num: u32,
    pub state: c_int,
    pub qp_type: c_int,
}

/// Frozen `struct ibv_context_ops` layout (32 function pointers on x86_64).
#[repr(C)]
pub struct IbvContextOps {
    pub _compat_query_device: *const c_void,
    pub _compat_query_port: *const c_void,
    pub _compat_alloc_pd: *const c_void,
    pub _compat_dealloc_pd: *const c_void,
    pub _compat_reg_mr: *const c_void,
    pub _compat_rereg_mr: *const c_void,
    pub _compat_dereg_mr: *const c_void,
    pub alloc_mw: *const c_void,
    pub bind_mw: *const c_void,
    pub dealloc_mw: *const c_void,
    pub _compat_create_cq: *const c_void,
    pub poll_cq: Option<unsafe extern "C" fn(*mut IbvCq, c_int, *mut IbvWc) -> c_int>,
    pub req_notify_cq: Option<unsafe extern "C" fn(*mut IbvCq, c_int) -> c_int>,
    pub _compat_cq_event: *const c_void,
    pub _compat_resize_cq: *const c_void,
    pub _compat_destroy_cq: *const c_void,
    pub _compat_create_srq: *const c_void,
    pub _compat_modify_srq: *const c_void,
    pub _compat_query_srq: *const c_void,
    pub _compat_destroy_srq: *const c_void,
    pub post_srq_recv: *const c_void,
    pub _compat_create_qp: *const c_void,
    pub _compat_query_qp: *const c_void,
    pub _compat_modify_qp: *const c_void,
    pub _compat_destroy_qp: *const c_void,
    pub post_send:
        Option<unsafe extern "C" fn(*mut IbvQp, *mut IbvSendWr, *mut *mut IbvSendWr) -> c_int>,
    pub post_recv: *const c_void,
    pub _compat_create_ah: *const c_void,
    pub _compat_destroy_ah: *const c_void,
    pub _compat_attach_mcast: *const c_void,
    pub _compat_detach_mcast: *const c_void,
    pub _compat_async_event: *const c_void,
}

#[repr(C)]
pub struct IbvContext {
    pub device: *mut IbvDevice,
    pub ops: IbvContextOps,
    pub cmd_fd: c_int,
    pub async_fd: c_int,
    pub num_comp_vectors: c_int,
}

/// Matches `sizeof(struct ibv_device_attr) == 0xe8` verified in `libibverbs.so.1` 61.0.
#[repr(C)]
#[derive(Clone, Copy)]
pub struct IbvDeviceAttr {
    pub fw_ver: [u8; 64],
    pub node_guid: u64,
    pub sys_image_guid: u64,
    pub max_mr_size: u64,
    pub page_size_cap: u64,
    pub vendor_id: u32,
    pub vendor_part_id: u32,
    pub hw_ver: u32,
    pub max_qp: i32,
    pub max_qp_wr: i32,
    pub device_cap_flags: u32,
    pub max_sge: i32,
    pub max_sge_rd: i32,
    pub max_cq: i32,
    pub max_cqe: i32,
    pub max_mr: i32,
    pub max_pd: i32,
    pub max_qp_rd_atom: i32,
    pub max_ee_rd_atom: i32,
    pub max_res_rd_atom: i32,
    pub max_qp_init_rd_atom: i32,
    pub max_ee_init_rd_atom: i32,
    pub atomic_cap: i32,
    pub max_ee: i32,
    pub max_rdd: i32,
    pub max_mw: i32,
    pub max_raw_ipv6_qp: i32,
    pub max_raw_ethy_qp: i32,
    pub max_mcast_grp: i32,
    pub max_mcast_qp_attach: i32,
    pub max_total_mcast_qp_attach: i32,
    pub max_ah: i32,
    pub max_fmr: i32,
    pub max_map_per_fmr: i32,
    pub max_srq: i32,
    pub max_srq_wr: i32,
    pub max_srq_sge: i32,
    pub max_pkeys: u16,
    pub local_ca_ack_delay: u8,
    pub phys_port_cnt: u8,
}

/// Matches `sizeof(struct ibv_port_attr) == 0x30` verified in `libibverbs.so.1` 61.0.
#[repr(C)]
#[derive(Clone, Copy, Default)]
pub struct IbvPortAttr {
    pub state: c_int,
    pub max_mtu: c_int,
    pub active_mtu: c_int,
    pub gid_tbl_len: c_int,
    pub port_cap_flags: u32,
    pub max_msg_sz: u32,
    pub bad_pkey_cntr: u32,
    pub qkey_viol_cntr: u32,
    pub pkey_tbl_len: u16,
    pub lid: u16,
    pub sm_lid: u16,
    pub lmc: u8,
    pub max_vl_num: u8,
    pub sm_sl: u8,
    pub subnet_timeout: u8,
    pub init_type_reply: u8,
    pub active_width: u8,
    pub active_speed: u8,
    pub phys_state: u8,
    pub link_layer: u8,
    pub flags: u8,
}

// Compile-time ABI layout checks for rdma-core 61.0 on x86_64.
// These structs are passed directly to dynamically loaded libibverbs.so.1 symbols;
// a size mismatch indicates an incompatible ABI definition.
const _: () = assert!(std::mem::size_of::<IbvDeviceAttr>() == 0xe8);
const _: () = assert!(std::mem::size_of::<IbvPortAttr>() == 0x30);
const _: () = assert!(
    std::mem::size_of::<IbvContextOps>() == 32 * std::mem::size_of::<*const c_void>()
);
const _: () = assert!(std::mem::size_of::<IbvGlobalRoute>() == 24);
const _: () = assert!(std::mem::size_of::<IbvAhAttr>() == 32);
const _: () = assert!(std::mem::size_of::<IbvQpCap>() == 20);
const _: () = assert!(std::mem::size_of::<IbvQpInitAttr>() == 64);
const _: () = assert!(std::mem::size_of::<IbvQpAttr>() == 140);
const _: () = assert!(std::mem::offset_of!(IbvQpAttr, ah_attr) == 56);
const _: () = assert!(std::mem::offset_of!(IbvQpAttr, pkey_index) == 120);
const _: () = assert!(std::mem::offset_of!(IbvQpAttr, rate_limit) == 136);
const _: () = assert!(std::mem::size_of::<IbvSge>() == 16);
const _: () = assert!(std::mem::size_of::<IbvSendWrRdma>() == 16);
const _: () = assert!(std::mem::size_of::<IbvSendWrUnion>() == 32);
const _: () = assert!(std::mem::size_of::<IbvSendWr>() == 128);
const _: () = assert!(std::mem::offset_of!(IbvSendWr, wr) == 40);
const _: () = assert!(std::mem::offset_of!(IbvSendWr, qp_type_and_extra) == 72);
const _: () = assert!(std::mem::size_of::<IbvWc>() == 48);
const _: () = assert!(std::mem::offset_of!(IbvWc, byte_len) == 20);
const _: () = assert!(std::mem::offset_of!(IbvWc, qp_num) == 28);

#[repr(C)]
#[derive(Clone, Copy, Default)]
pub struct IbvGlobalRoute {
    pub dgid: [u8; 16],
    pub flow_label: u32,
    pub sgid_index: u8,
    pub hop_limit: u8,
    pub traffic_class: u8,
    pub _pad: u8,
}

#[repr(C)]
#[derive(Clone, Copy, Default)]
pub struct IbvAhAttr {
    pub grh: IbvGlobalRoute,
    pub dlid: u16,
    pub sl: u8,
    pub src_path_bits: u8,
    pub static_rate: u8,
    pub is_global: u8,
    pub port_num: u8,
    pub _pad: u8,
}

#[repr(C)]
#[derive(Clone, Copy, Default)]
pub struct IbvQpCap {
    pub max_send_wr: u32,
    pub max_recv_wr: u32,
    pub max_send_sge: u32,
    pub max_recv_sge: u32,
    pub max_inline_data: u32,
}

#[repr(C)]
pub struct IbvQpInitAttr {
    pub qp_context: *mut c_void,
    pub send_cq: *mut IbvCq,
    pub recv_cq: *mut IbvCq,
    pub srq: *mut IbvSrq,
    pub cap: IbvQpCap,
    pub qp_type: c_int,
    pub sq_sig_all: c_int,
}

#[repr(C)]
#[derive(Clone, Copy, Default)]
pub struct IbvQpAttr {
    pub qp_state: c_int,
    pub cur_qp_state: c_int,
    pub path_mtu: c_int,
    pub path_mig_state: c_int,
    pub qkey: u32,
    pub rq_psn: u32,
    pub sq_psn: u32,
    pub dest_qp_num: u32,
    pub qp_access_flags: c_int,
    pub cap: IbvQpCap,
    pub ah_attr: IbvAhAttr,
    pub alt_ah_attr: IbvAhAttr,
    pub pkey_index: u16,
    pub alt_pkey_index: u16,
    pub en_sqd_async_notify: u8,
    pub sq_draining: u8,
    pub max_rd_atomic: u8,
    pub max_dest_rd_atomic: u8,
    pub min_rnr_timer: u8,
    pub port_num: u8,
    pub timeout: u8,
    pub retry_cnt: u8,
    pub rnr_retry: u8,
    pub alt_port_num: u8,
    pub alt_timeout: u8,
    pub _pad: u8,
    pub rate_limit: u32,
}

#[repr(C)]
#[derive(Clone, Copy, Default)]
pub struct IbvSge {
    pub addr: u64,
    pub length: u32,
    pub lkey: u32,
}

#[repr(C)]
#[derive(Clone, Copy, Default)]
pub struct IbvSendWrRdma {
    pub remote_addr: u64,
    pub rkey: u32,
    pub _pad: u32,
}

#[repr(C)]
#[derive(Clone, Copy)]
pub union IbvSendWrUnion {
    pub rdma: IbvSendWrRdma,
    pub raw: [u64; 4],
}

#[repr(C)]
pub struct IbvSendWr {
    pub wr_id: u64,
    pub next: *mut IbvSendWr,
    pub sg_list: *mut IbvSge,
    pub num_sge: c_int,
    pub opcode: c_int,
    pub send_flags: u32,
    pub imm_data_or_invalidate: u32,
    pub wr: IbvSendWrUnion,
    pub qp_type_and_extra: [u64; 7],
}

#[repr(C)]
#[derive(Clone, Copy, Default)]
pub struct IbvWc {
    pub wr_id: u64,
    pub status: c_int,
    pub opcode: c_int,
    pub vendor_err: u32,
    pub byte_len: u32,
    pub imm_data_or_invalidate: u32,
    pub qp_num: u32,
    pub src_qp: u32,
    pub wc_flags: c_int,
    pub pkey_index: u16,
    pub slid: u16,
    pub sl: u8,
    pub dlid_path_bits: u8,
    pub _pad: [u8; 2],
}

pub(crate) type FnGetDeviceList = unsafe extern "C" fn(*mut c_int) -> *mut *mut IbvDevice;
pub(crate) type FnFreeDeviceList = unsafe extern "C" fn(*mut *mut IbvDevice);
pub(crate) type FnGetDeviceName = unsafe extern "C" fn(*mut IbvDevice) -> *const c_char;
pub(crate) type FnOpenDevice = unsafe extern "C" fn(*mut IbvDevice) -> *mut IbvContext;
pub(crate) type FnCloseDevice = unsafe extern "C" fn(*mut IbvContext) -> c_int;
pub(crate) type FnQueryDevice = unsafe extern "C" fn(*mut IbvContext, *mut IbvDeviceAttr) -> c_int;
pub(crate) type FnQueryPort = unsafe extern "C" fn(*mut IbvContext, u8, *mut IbvPortAttr) -> c_int;
pub(crate) type FnQueryGid = unsafe extern "C" fn(*mut IbvContext, u8, c_int, *mut [u8; 16]) -> c_int;
pub(crate) type FnAllocPd = unsafe extern "C" fn(*mut IbvContext) -> *mut IbvPd;
pub(crate) type FnDeallocPd = unsafe extern "C" fn(*mut IbvPd) -> c_int;
pub(crate) type FnRegMr = unsafe extern "C" fn(*mut IbvPd, *mut c_void, usize, c_int) -> *mut IbvMr;
pub(crate) type FnRegDmabufMr =
    unsafe extern "C" fn(*mut IbvPd, u64, usize, u64, c_int, c_int) -> *mut IbvMr;
pub(crate) type FnDeregMr = unsafe extern "C" fn(*mut IbvMr) -> c_int;
pub(crate) type FnCreateCompChannel = unsafe extern "C" fn(*mut IbvContext) -> *mut IbvCompChannel;
pub(crate) type FnDestroyCompChannel = unsafe extern "C" fn(*mut IbvCompChannel) -> c_int;
pub(crate) type FnCreateCq = unsafe extern "C" fn(
    *mut IbvContext,
    c_int,
    *mut c_void,
    *mut IbvCompChannel,
    c_int,
) -> *mut IbvCq;
pub(crate) type FnDestroyCq = unsafe extern "C" fn(*mut IbvCq) -> c_int;
pub(crate) type FnGetCqEvent =
    unsafe extern "C" fn(*mut IbvCompChannel, *mut *mut IbvCq, *mut *mut c_void) -> c_int;
pub(crate) type FnAckCqEvents = unsafe extern "C" fn(*mut IbvCq, u32);
pub(crate) type FnCreateQp = unsafe extern "C" fn(*mut IbvPd, *mut IbvQpInitAttr) -> *mut IbvQp;
pub(crate) type FnModifyQp = unsafe extern "C" fn(*mut IbvQp, *mut IbvQpAttr, c_int) -> c_int;
pub(crate) type FnDestroyQp = unsafe extern "C" fn(*mut IbvQp) -> c_int;

pub(crate) struct VerbsSyms {
    pub(crate) _lib: Option<Library>,
    pub(crate) get_device_list: FnGetDeviceList,
    pub(crate) free_device_list: FnFreeDeviceList,
    pub(crate) get_device_name: FnGetDeviceName,
    pub(crate) open_device: FnOpenDevice,
    pub(crate) close_device: FnCloseDevice,
    pub(crate) query_device: FnQueryDevice,
    pub(crate) query_port: FnQueryPort,
    pub(crate) query_gid: FnQueryGid,
    pub(crate) alloc_pd: FnAllocPd,
    pub(crate) dealloc_pd: FnDeallocPd,
    pub(crate) reg_mr: FnRegMr,
    pub(crate) reg_dmabuf_mr: Option<FnRegDmabufMr>,
    pub(crate) dereg_mr: FnDeregMr,
    pub(crate) create_comp_channel: FnCreateCompChannel,
    pub(crate) destroy_comp_channel: FnDestroyCompChannel,
    pub(crate) create_cq: FnCreateCq,
    pub(crate) destroy_cq: FnDestroyCq,
    pub(crate) get_cq_event: Option<FnGetCqEvent>,
    pub(crate) ack_cq_events: Option<FnAckCqEvents>,
    pub(crate) create_qp: FnCreateQp,
    pub(crate) modify_qp: FnModifyQp,
    pub(crate) destroy_qp: FnDestroyQp,
}

impl VerbsSyms {
    unsafe fn load_sym<T: Copy>(lib: &Library, name: &[u8]) -> Result<T, RdmaError> {
        let sym = lib
            .get::<T>(name)
            .map_err(|e| RdmaError::LibLoad(format!("{}: {e}", String::from_utf8_lossy(name))))?;
        Ok(*sym)
    }

    pub(crate) fn load() -> Result<Self, RdmaError> {
        // SAFETY: Loading the system libibverbs shared object by soname.
        let lib = unsafe { Library::new(LIBIBVERBS_SONAME) }
            .map_err(|e| RdmaError::LibLoad(format!("{LIBIBVERBS_SONAME}: {e}")))?;
        unsafe {
            let reg_dmabuf_mr = lib
                .get::<FnRegDmabufMr>(b"ibv_reg_dmabuf_mr\0")
                .ok()
                .map(|s| *s);
            let get_cq_event = lib
                .get::<FnGetCqEvent>(b"ibv_get_cq_event\0")
                .ok()
                .map(|s| *s);
            let ack_cq_events = lib
                .get::<FnAckCqEvents>(b"ibv_ack_cq_events\0")
                .ok()
                .map(|s| *s);
            Ok(Self {
                get_device_list: Self::load_sym(&lib, b"ibv_get_device_list\0")?,
                free_device_list: Self::load_sym(&lib, b"ibv_free_device_list\0")?,
                get_device_name: Self::load_sym(&lib, b"ibv_get_device_name\0")?,
                open_device: Self::load_sym(&lib, b"ibv_open_device\0")?,
                close_device: Self::load_sym(&lib, b"ibv_close_device\0")?,
                query_device: Self::load_sym(&lib, b"ibv_query_device\0")?,
                query_port: Self::load_sym(&lib, b"ibv_query_port\0")?,
                query_gid: Self::load_sym(&lib, b"ibv_query_gid\0")?,
                alloc_pd: Self::load_sym(&lib, b"ibv_alloc_pd\0")?,
                dealloc_pd: Self::load_sym(&lib, b"ibv_dealloc_pd\0")?,
                reg_mr: Self::load_sym(&lib, b"ibv_reg_mr\0")?,
                reg_dmabuf_mr,
                dereg_mr: Self::load_sym(&lib, b"ibv_dereg_mr\0")?,
                create_comp_channel: Self::load_sym(&lib, b"ibv_create_comp_channel\0")?,
                destroy_comp_channel: Self::load_sym(&lib, b"ibv_destroy_comp_channel\0")?,
                create_cq: Self::load_sym(&lib, b"ibv_create_cq\0")?,
                destroy_cq: Self::load_sym(&lib, b"ibv_destroy_cq\0")?,
                get_cq_event,
                ack_cq_events,
                create_qp: Self::load_sym(&lib, b"ibv_create_qp\0")?,
                modify_qp: Self::load_sym(&lib, b"ibv_modify_qp\0")?,
                destroy_qp: Self::load_sym(&lib, b"ibv_destroy_qp\0")?,
                _lib: Some(lib),
            })
        }
    }
}

pub(crate) fn last_errno() -> i32 {
    std::io::Error::last_os_error().raw_os_error().unwrap_or(0)
}

/// Convert a verb return code where negative values indicate `errno` is set.
pub(crate) fn verb_errno_from_ret(rc: c_int) -> i32 {
    if rc < 0 {
        let e = last_errno();
        if e != 0 {
            e
        } else {
            rc
        }
    } else {
        rc
    }
}

/// Convert a verb return code that is normally a direct positive errno (or `-errno`),
/// falling back to `last_errno()` on `-1` and avoiding `i32::MIN.abs()` overflow.
pub(crate) fn verb_errno_direct(rc: c_int) -> i32 {
    if rc == -1 {
        let e = last_errno();
        if e != 0 {
            e
        } else {
            rc
        }
    } else {
        rc.unsigned_abs().min(i32::MAX as u32) as i32
    }
}

/// List available RDMA device names via `ibv_get_device_list`.
pub fn list_devices() -> Result<Vec<String>, RdmaError> {
    let syms = VerbsSyms::load()?;
    let mut count: c_int = 0;
    // SAFETY: valid output pointer for `ibv_get_device_list`.
    let list = unsafe { (syms.get_device_list)(&mut count) };
    if list.is_null() {
        return Err(RdmaError::Syscall {
            op: "ibv_get_device_list",
            errno: last_errno(),
        });
    }
    let mut names = Vec::with_capacity(count.max(0) as usize);
    for i in 0..(count.max(0) as isize) {
        // SAFETY: `list` contains `count` valid device pointers.
        let dev = unsafe { *list.offset(i) };
        if dev.is_null() {
            continue;
        }
        let cname = unsafe { (syms.get_device_name)(dev) };
        if !cname.is_null() {
            names.push(
                unsafe { CStr::from_ptr(cname) }
                    .to_string_lossy()
                    .into_owned(),
            );
        }
    }
    unsafe { (syms.free_device_list)(list) };
    Ok(names)
}

pub(crate) struct PendingWr {
    pub(crate) wr_id: u64,
    pub(crate) signaled: bool,
    pub(crate) local_mr_id: Option<u64>,
}

pub(crate) struct MrEntry {
    pub(crate) mr: *mut IbvMr,
    pub(crate) lkey: u32,
    pub(crate) in_flight: usize,
}

pub(crate) struct CqEntry {
    pub(crate) cq: *mut IbvCq,
    pub(crate) channel: *mut IbvCompChannel,
    pub(crate) unacked_events: u32,
    pub(crate) sticky_poll_err: Option<i32>,
}

pub(crate) struct QpEntry {
    pub(crate) qp: *mut IbvQp,
    pub(crate) qpn: u32,
    pub(crate) pending_wrs: VecDeque<PendingWr>,
}

/// Real `libibverbs` backend loaded dynamically at runtime.
pub struct VerbsBackend {
    pub(crate) syms: VerbsSyms,
    pub(crate) ctx: *mut IbvContext,
    pub(crate) pd: *mut IbvPd,
    pub(crate) caps: RdmaCapabilities,
    pub(crate) next_mr_id: u64,
    pub(crate) next_cq_id: u32,
    pub(crate) next_qp_id: u32,
    pub(crate) mrs: HashMap<u64, MrEntry>,
    pub(crate) lkey_to_mr: HashMap<u32, u64>,
    pub(crate) cqs: HashMap<u32, CqEntry>,
    pub(crate) qps: HashMap<u32, QpEntry>,
    pub(crate) qpn_to_qp_id: HashMap<u32, u32>,
    pub(crate) wc_scratch: Vec<IbvWc>,
}

// SAFETY: `VerbsBackend` uniquely owns its `libibverbs` context, PD, MRs, CQs,
// and QPs. Moving ownership across threads is safe when accessed from one
// thread at a time (`!Sync`).
unsafe impl Send for VerbsBackend {}

impl RdmaBackend for VerbsBackend {
    fn capabilities(&self) -> &RdmaCapabilities {
        &self.caps
    }

    fn query_gid(&self, port: u8, gid_index: u8) -> Result<[u8; 16], RdmaError> {
        self.query_gid_impl(port, gid_index)
    }

    fn query_port_lid(&self, port: u8) -> Result<u16, RdmaError> {
        self.query_port_lid_impl(port)
    }

    unsafe fn reg_mr(
        &mut self,
        addr: *mut u8,
        len: usize,
        access: u32,
    ) -> Result<MrHandle, RdmaError> {
        self.reg_mr_impl(addr, len, access)
    }

    fn reg_dmabuf_mr(
        &mut self,
        fd: RawFd,
        offset: u64,
        len: usize,
        iova: u64,
        access: u32,
    ) -> Result<MrHandle, RdmaError> {
        self.reg_dmabuf_mr_impl(fd, offset, len, iova, access)
    }

    fn dereg_mr(&mut self, mr: MrHandle) -> Result<(), RdmaError> {
        self.dereg_mr_impl(mr)
    }

    fn create_cq(&mut self, depth: u32, use_comp_channel: bool) -> Result<CqHandle, RdmaError> {
        self.create_cq_impl(depth, use_comp_channel)
    }

    fn destroy_cq(&mut self, cq: CqHandle) -> Result<(), RdmaError> {
        self.destroy_cq_impl(cq)
    }

    fn create_qp(
        &mut self,
        send_cq: CqHandle,
        recv_cq: CqHandle,
        cfg: &QpInitConfig,
    ) -> Result<QpHandle, RdmaError> {
        self.create_qp_impl(send_cq, recv_cq, cfg)
    }

    fn modify_qp_init(
        &mut self,
        qp: QpHandle,
        port: u8,
        pkey_index: u16,
        access: u32,
    ) -> Result<(), RdmaError> {
        self.modify_qp_init_impl(qp, port, pkey_index, access)
    }

    fn modify_qp_rtr(
        &mut self,
        qp: QpHandle,
        port: u8,
        remote: &RdmaEndpointInfo,
        local_gid_index: u8,
    ) -> Result<(), RdmaError> {
        self.modify_qp_rtr_impl(qp, port, remote, local_gid_index)
    }

    fn modify_qp_rts(
        &mut self,
        qp: QpHandle,
        sq_psn: u32,
        timeout: u8,
        retry_cnt: u8,
        rnr_retry: u8,
        max_rd_atomic: u8,
    ) -> Result<(), RdmaError> {
        self.modify_qp_rts_impl(qp, sq_psn, timeout, retry_cnt, rnr_retry, max_rd_atomic)
    }

    fn destroy_qp(&mut self, qp: QpHandle) -> Result<(), RdmaError> {
        self.destroy_qp_impl(qp)
    }

    fn post_rdma_write(
        &mut self,
        qp: QpHandle,
        wr_id: u64,
        local: &MrInfo,
        local_offset: usize,
        len: usize,
        remote: &RdmaDesc,
        signaled: bool,
    ) -> Result<(), RdmaError> {
        self.post_one_sided(
            qp,
            wr_id,
            local,
            local_offset,
            len,
            remote,
            signaled,
            IBV_WR_RDMA_WRITE,
        )
    }

    fn post_rdma_read(
        &mut self,
        qp: QpHandle,
        wr_id: u64,
        local: &MrInfo,
        local_offset: usize,
        len: usize,
        remote: &RdmaDesc,
        signaled: bool,
    ) -> Result<(), RdmaError> {
        self.post_one_sided(
            qp,
            wr_id,
            local,
            local_offset,
            len,
            remote,
            signaled,
            IBV_WR_RDMA_READ,
        )
    }

    fn poll_cq_into(
        &mut self,
        cq: CqHandle,
        out: &mut Vec<WorkCompletion>,
        max_entries: usize,
    ) -> Result<usize, RdmaError> {
        self.poll_cq_into_impl(cq, out, max_entries)
    }

    fn req_notify_cq(&mut self, cq: CqHandle, solicited_only: bool) -> Result<(), RdmaError> {
        self.req_notify_cq_impl(cq, solicited_only)
    }

    fn comp_channel_fd(&self, cq: CqHandle) -> Option<RawFd> {
        self.comp_channel_fd_impl(cq)
    }
}

impl Drop for VerbsBackend {
    fn drop(&mut self) {
        unsafe {
            for (_, entry) in self.qps.drain() {
                (self.syms.destroy_qp)(entry.qp);
            }
            for (_, entry) in self.cqs.drain() {
                if entry.unacked_events > 0 {
                    if let Some(ack_fn) = self.syms.ack_cq_events {
                        ack_fn(entry.cq, entry.unacked_events);
                    }
                }
                (self.syms.destroy_cq)(entry.cq);
                if !entry.channel.is_null() {
                    (self.syms.destroy_comp_channel)(entry.channel);
                }
            }
            for (_, entry) in self.mrs.drain() {
                (self.syms.dereg_mr)(entry.mr);
            }
            if !self.pd.is_null() {
                (self.syms.dealloc_pd)(self.pd);
            }
            if !self.ctx.is_null() {
                (self.syms.close_device)(self.ctx);
            }
        }
    }
}
