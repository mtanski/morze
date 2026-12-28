//! Dynamic `libibverbs.so.1` backend supporting InfiniBand, HW RoCEv2, and SoftRoCE (`rdma_rxe`).
//!
//! Built without requiring `libibverbs-dev` headers by loading `libibverbs.so.1` at
//! runtime via `libloading` and defining ABI-compatible `#[repr(C)]` structures for
//! `rdma-core` 61.0 on x86_64.
//!
//! Note: in `rdma-core` 61.0, `ibv_post_send`, `ibv_post_recv`, `ibv_poll_cq`, and
//! `ibv_req_notify_cq` are inline wrappers around function pointers in
//! `ibv_context.ops`. This module invokes those pointers directly.

use std::collections::HashMap;
use std::ffi::{CStr, CString};
use std::os::raw::{c_char, c_int, c_void};
use std::os::unix::io::RawFd;
use std::ptr;

use libloading::Library;

use crate::wire::{RdmaDesc, RdmaEndpointInfo, RdmaTransport};
use crate::{
    CqHandle, MrHandle, MrInfo, QpHandle, QpInitConfig, RdmaBackend, RdmaCapabilities, RdmaError,
    WcStatus, WorkCompletion,
};

const LIBIBVERBS_SONAME: &str = "libibverbs.so.1";

const IBV_QPT_RC: c_int = 2;

const IBV_QPS_INIT: c_int = 1;
const IBV_QPS_RTR: c_int = 2;
const IBV_QPS_RTS: c_int = 3;

const IBV_QP_STATE: c_int = 1 << 0;
const IBV_QP_ACCESS_FLAGS: c_int = 1 << 3;
const IBV_QP_PKEY_INDEX: c_int = 1 << 4;
const IBV_QP_PORT: c_int = 1 << 5;
const IBV_QP_AV: c_int = 1 << 7;
const IBV_QP_PATH_MTU: c_int = 1 << 8;
const IBV_QP_TIMEOUT: c_int = 1 << 9;
const IBV_QP_RETRY_CNT: c_int = 1 << 10;
const IBV_QP_RNR_RETRY: c_int = 1 << 11;
const IBV_QP_RQ_PSN: c_int = 1 << 12;
const IBV_QP_MAX_QP_RD_ATOMIC: c_int = 1 << 13;
const IBV_QP_MIN_RNR_TIMER: c_int = 1 << 15;
const IBV_QP_SQ_PSN: c_int = 1 << 16;
const IBV_QP_MAX_DEST_RD_ATOMIC: c_int = 1 << 17;
const IBV_QP_DEST_QPN: c_int = 1 << 20;

const IBV_WR_RDMA_WRITE: c_int = 0;
const IBV_WR_RDMA_READ: c_int = 4;
const IBV_SEND_SIGNALED: u32 = 1 << 1;

const IBV_MTU_256: c_int = 1;
const IBV_MTU_512: c_int = 2;
const IBV_MTU_1024: c_int = 3;
const IBV_MTU_2048: c_int = 4;
const IBV_MTU_4096: c_int = 5;

fn mtu_to_enum(mtu: u32) -> c_int {
    match mtu {
        0..=256 => IBV_MTU_256,
        257..=512 => IBV_MTU_512,
        513..=1024 => IBV_MTU_1024,
        1025..=2048 => IBV_MTU_2048,
        _ => IBV_MTU_4096,
    }
}

fn enum_to_mtu(val: c_int) -> u32 {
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
const _: () = assert!(std::mem::size_of::<IbvSge>() == 16);
const _: () = assert!(std::mem::size_of::<IbvSendWrRdma>() == 16);
const _: () = assert!(std::mem::size_of::<IbvWc>() == 48);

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
    pub raw: [u64; 3],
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
    pub qp_type_and_extra: [u64; 4],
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

type FnGetDeviceList = unsafe extern "C" fn(*mut c_int) -> *mut *mut IbvDevice;
type FnFreeDeviceList = unsafe extern "C" fn(*mut *mut IbvDevice);
type FnGetDeviceName = unsafe extern "C" fn(*mut IbvDevice) -> *const c_char;
type FnOpenDevice = unsafe extern "C" fn(*mut IbvDevice) -> *mut IbvContext;
type FnCloseDevice = unsafe extern "C" fn(*mut IbvContext) -> c_int;
type FnQueryDevice = unsafe extern "C" fn(*mut IbvContext, *mut IbvDeviceAttr) -> c_int;
type FnQueryPort = unsafe extern "C" fn(*mut IbvContext, u8, *mut IbvPortAttr) -> c_int;
type FnQueryGid = unsafe extern "C" fn(*mut IbvContext, u8, c_int, *mut [u8; 16]) -> c_int;
type FnAllocPd = unsafe extern "C" fn(*mut IbvContext) -> *mut IbvPd;
type FnDeallocPd = unsafe extern "C" fn(*mut IbvPd) -> c_int;
type FnRegMr = unsafe extern "C" fn(*mut IbvPd, *mut c_void, usize, c_int) -> *mut IbvMr;
type FnRegDmabufMr =
    unsafe extern "C" fn(*mut IbvPd, u64, usize, u64, c_int, c_int) -> *mut IbvMr;
type FnDeregMr = unsafe extern "C" fn(*mut IbvMr) -> c_int;
type FnCreateCompChannel = unsafe extern "C" fn(*mut IbvContext) -> *mut IbvCompChannel;
type FnDestroyCompChannel = unsafe extern "C" fn(*mut IbvCompChannel) -> c_int;
type FnCreateCq =
    unsafe extern "C" fn(*mut IbvContext, c_int, *mut c_void, *mut IbvCompChannel, c_int) -> *mut IbvCq;
type FnDestroyCq = unsafe extern "C" fn(*mut IbvCq) -> c_int;
type FnGetCqEvent =
    unsafe extern "C" fn(*mut IbvCompChannel, *mut *mut IbvCq, *mut *mut c_void) -> c_int;
type FnAckCqEvents = unsafe extern "C" fn(*mut IbvCq, u32);
type FnCreateQp = unsafe extern "C" fn(*mut IbvPd, *mut IbvQpInitAttr) -> *mut IbvQp;
type FnModifyQp = unsafe extern "C" fn(*mut IbvQp, *mut IbvQpAttr, c_int) -> c_int;
type FnDestroyQp = unsafe extern "C" fn(*mut IbvQp) -> c_int;

struct VerbsSyms {
    _lib: Library,
    get_device_list: FnGetDeviceList,
    free_device_list: FnFreeDeviceList,
    get_device_name: FnGetDeviceName,
    open_device: FnOpenDevice,
    close_device: FnCloseDevice,
    query_device: FnQueryDevice,
    query_port: FnQueryPort,
    query_gid: FnQueryGid,
    alloc_pd: FnAllocPd,
    dealloc_pd: FnDeallocPd,
    reg_mr: FnRegMr,
    reg_dmabuf_mr: Option<FnRegDmabufMr>,
    dereg_mr: FnDeregMr,
    create_comp_channel: FnCreateCompChannel,
    destroy_comp_channel: FnDestroyCompChannel,
    create_cq: FnCreateCq,
    destroy_cq: FnDestroyCq,
    get_cq_event: Option<FnGetCqEvent>,
    ack_cq_events: Option<FnAckCqEvents>,
    create_qp: FnCreateQp,
    modify_qp: FnModifyQp,
    destroy_qp: FnDestroyQp,
}

impl VerbsSyms {
    unsafe fn load_sym<T: Copy>(lib: &Library, name: &[u8]) -> Result<T, RdmaError> {
        let sym = lib
            .get::<T>(name)
            .map_err(|e| RdmaError::LibLoad(format!("{}: {e}", String::from_utf8_lossy(name))))?;
        Ok(*sym)
    }

    fn load() -> Result<Self, RdmaError> {
        // SAFETY: Loading the system libibverbs shared object by soname.
        let lib = unsafe { Library::new(LIBIBVERBS_SONAME) }
            .map_err(|e| RdmaError::LibLoad(format!("{LIBIBVERBS_SONAME}: {e}")))?;
        unsafe {
            let reg_dmabuf_mr = lib.get::<FnRegDmabufMr>(b"ibv_reg_dmabuf_mr\0").ok().map(|s| *s);
            let get_cq_event = lib.get::<FnGetCqEvent>(b"ibv_get_cq_event\0").ok().map(|s| *s);
            let ack_cq_events = lib.get::<FnAckCqEvents>(b"ibv_ack_cq_events\0").ok().map(|s| *s);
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
                _lib: lib,
            })
        }
    }
}

fn last_errno() -> i32 {
    std::io::Error::last_os_error().raw_os_error().unwrap_or(0)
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
            names.push(unsafe { CStr::from_ptr(cname) }.to_string_lossy().into_owned());
        }
    }
    unsafe { (syms.free_device_list)(list) };
    Ok(names)
}

struct CqEntry {
    cq: *mut IbvCq,
    channel: *mut IbvCompChannel,
    unacked_events: u32,
}

/// Real `libibverbs` backend loaded dynamically at runtime.
pub struct VerbsBackend {
    syms: VerbsSyms,
    ctx: *mut IbvContext,
    pd: *mut IbvPd,
    caps: RdmaCapabilities,
    next_mr_id: u64,
    next_cq_id: u32,
    next_qp_id: u32,
    mrs: HashMap<u64, *mut IbvMr>,
    cqs: HashMap<u32, CqEntry>,
    qps: HashMap<u32, *mut IbvQp>,
    wc_scratch: Vec<IbvWc>,
}

// SAFETY: `VerbsBackend` uniquely owns its `libibverbs` context, PD, MRs, CQs,
// and QPs. Moving ownership across threads is safe when accessed from one
// thread at a time (`!Sync`).
unsafe impl Send for VerbsBackend {}

impl VerbsBackend {
    /// Open the named RDMA device (e.g. `"rxe0"`, `"mlx5_0"`) and query port capabilities.
    pub fn open(dev_name: &str, port: u8) -> Result<Self, RdmaError> {
        let target = CString::new(dev_name)
            .map_err(|_| RdmaError::InvalidArgument("device name contains NUL".into()))?;
        let syms = VerbsSyms::load()?;

        let mut count: c_int = 0;
        let list = unsafe { (syms.get_device_list)(&mut count) };
        if list.is_null() {
            return Err(RdmaError::Syscall {
                op: "ibv_get_device_list",
                errno: last_errno(),
            });
        }

        let mut chosen: *mut IbvDevice = ptr::null_mut();
        for i in 0..(count.max(0) as isize) {
            let dev = unsafe { *list.offset(i) };
            if dev.is_null() {
                continue;
            }
            let cname = unsafe { (syms.get_device_name)(dev) };
            if !cname.is_null() && unsafe { CStr::from_ptr(cname) } == target.as_c_str() {
                chosen = dev;
                break;
            }
        }

        if chosen.is_null() {
            unsafe { (syms.free_device_list)(list) };
            return Err(RdmaError::DeviceNotFound(dev_name.to_string()));
        }

        let ctx = unsafe { (syms.open_device)(chosen) };
        unsafe { (syms.free_device_list)(list) };
        if ctx.is_null() {
            return Err(RdmaError::Syscall {
                op: "ibv_open_device",
                errno: last_errno(),
            });
        }

        let pd = unsafe { (syms.alloc_pd)(ctx) };
        if pd.is_null() {
            let errno = last_errno();
            unsafe { (syms.close_device)(ctx) };
            return Err(RdmaError::Syscall {
                op: "ibv_alloc_pd",
                errno,
            });
        }

        let mut dev_attr: IbvDeviceAttr = unsafe { std::mem::zeroed() };
        let rc = unsafe { (syms.query_device)(ctx, &mut dev_attr) };
        if rc != 0 {
            unsafe {
                (syms.dealloc_pd)(pd);
                (syms.close_device)(ctx);
            }
            return Err(RdmaError::Syscall {
                op: "ibv_query_device",
                errno: rc.abs(),
            });
        }

        // Runtime sanity check matching the rdma-core 61.0 IbvDeviceAttr layout:
        // guard against shifted field offsets from an incompatible libibverbs build.
        if port == 0 || dev_attr.phys_port_cnt < port || dev_attr.max_qp_wr <= 0 {
            unsafe {
                (syms.dealloc_pd)(pd);
                (syms.close_device)(ctx);
            }
            return Err(RdmaError::NotAvailable(format!(
                "device {dev_name} returned invalid attributes (phys_port_cnt={}, max_qp_wr={}, requested port={port}); possible libibverbs ABI mismatch with rdma-core 61.0",
                dev_attr.phys_port_cnt, dev_attr.max_qp_wr
            )));
        }

        let mut port_attr = IbvPortAttr::default();
        let rc = unsafe { (syms.query_port)(ctx, port, &mut port_attr) };
        if rc != 0 {
            unsafe {
                (syms.dealloc_pd)(pd);
                (syms.close_device)(ctx);
            }
            return Err(RdmaError::Syscall {
                op: "ibv_query_port",
                errno: rc.abs(),
            });
        }

        let caps = RdmaCapabilities {
            max_qp_wr: dev_attr.max_qp_wr.max(1) as u32,
            max_sge: dev_attr.max_sge.max(1) as u32,
            max_rd_atomic: dev_attr.max_qp_rd_atom.clamp(1, u8::MAX as i32) as u8,
            active_mtu: enum_to_mtu(port_attr.active_mtu),
            max_mr_size: dev_attr.max_mr_size,
        };

        Ok(Self {
            syms,
            ctx,
            pd,
            caps,
            next_mr_id: 1,
            next_cq_id: 1,
            next_qp_id: 1,
            mrs: HashMap::new(),
            cqs: HashMap::new(),
            qps: HashMap::new(),
            wc_scratch: vec![IbvWc::default(); 64],
        })
    }

    #[allow(clippy::too_many_arguments)]
    fn post_one_sided(
        &mut self,
        qp: QpHandle,
        wr_id: u64,
        local: &MrInfo,
        local_offset: usize,
        len: usize,
        remote: &RdmaDesc,
        signaled: bool,
        opcode: c_int,
    ) -> Result<(), RdmaError> {
        let qp_ptr = *self
            .qps
            .get(&qp.id)
            .ok_or_else(|| RdmaError::InvalidArgument(format!("unknown qp {}", qp.id)))?;
        let post_send = unsafe { (*self.ctx).ops.post_send }
            .ok_or_else(|| RdmaError::NotAvailable("ctx.ops.post_send is null".into()))?;

        let sge_len = u32::try_from(len).map_err(|_| {
            RdmaError::InvalidArgument(format!("transfer len {len} exceeds u32::MAX"))
        })?;
        let end = local_offset
            .checked_add(len)
            .ok_or_else(|| RdmaError::InvalidArgument("local MR slice overflow".into()))?;
        if end > local.len {
            return Err(RdmaError::InvalidArgument(format!(
                "local MR slice [{local_offset}, {end}) exceeds length {}",
                local.len
            )));
        }
        if len > remote.len as usize {
            return Err(RdmaError::InvalidArgument(format!(
                "transfer len {len} exceeds remote descriptor len {}",
                remote.len
            )));
        }
        remote.remote_addr.checked_add(len as u64).ok_or_else(|| {
            RdmaError::InvalidArgument("remote RDMA range overflow".into())
        })?;

        let mut sge = IbvSge {
            addr: local.addr + local_offset as u64,
            length: sge_len,
            lkey: local.lkey,
        };
        let mut wr = IbvSendWr {
            wr_id,
            next: ptr::null_mut(),
            sg_list: &mut sge,
            num_sge: 1,
            opcode,
            send_flags: if signaled { IBV_SEND_SIGNALED } else { 0 },
            imm_data_or_invalidate: 0,
            wr: IbvSendWrUnion {
                rdma: IbvSendWrRdma {
                    remote_addr: remote.remote_addr,
                    rkey: remote.rkey,
                    _pad: 0,
                },
            },
            qp_type_and_extra: [0; 4],
        };
        let mut bad_wr: *mut IbvSendWr = ptr::null_mut();
        let rc = unsafe { post_send(qp_ptr, &mut wr, &mut bad_wr) };
        if rc != 0 {
            return Err(RdmaError::Syscall {
                op: "ibv_post_send",
                errno: rc.abs(),
            });
        }
        Ok(())
    }
    /// Wait for and consume one completion channel event for `cq`.
    ///
    /// Tracks the unacknowledged event count so `destroy_cq` / `Drop` can call
    /// `ibv_ack_cq_events` before `ibv_destroy_cq` and avoid deadlocking.
    pub fn get_cq_event(&mut self, cq: CqHandle) -> Result<(), RdmaError> {
        let get_ev = self.syms.get_cq_event.ok_or_else(|| {
            RdmaError::NotAvailable("ibv_get_cq_event symbol not present".into())
        })?;
        let channel = {
            let entry = self
                .cqs
                .get(&cq.id)
                .ok_or_else(|| RdmaError::InvalidArgument(format!("unknown cq {}", cq.id)))?;
            if entry.channel.is_null() {
                return Err(RdmaError::InvalidArgument(
                    "CQ has no completion channel".into(),
                ));
            }
            entry.channel
        };
        let mut ev_cq: *mut IbvCq = ptr::null_mut();
        let mut ev_ctx: *mut c_void = ptr::null_mut();
        let rc = unsafe { get_ev(channel, &mut ev_cq, &mut ev_ctx) };
        if rc != 0 {
            return Err(RdmaError::Syscall {
                op: "ibv_get_cq_event",
                errno: last_errno(),
            });
        }
        if let Some(entry) = self.cqs.values_mut().find(|e| e.cq == ev_cq) {
            entry.unacked_events = entry.unacked_events.saturating_add(1);
        } else if let Some(ack_fn) = self.syms.ack_cq_events {
            if !ev_cq.is_null() {
                unsafe { ack_fn(ev_cq, 1) };
            }
        }
        Ok(())
    }

    /// Acknowledge up to `count` completion channel events for `cq`.
    pub fn ack_cq_events(&mut self, cq: CqHandle, count: u32) -> Result<(), RdmaError> {
        if count == 0 {
            return Ok(());
        }
        let ack_fn = self.syms.ack_cq_events.ok_or_else(|| {
            RdmaError::NotAvailable("ibv_ack_cq_events symbol not present".into())
        })?;
        let entry = self
            .cqs
            .get_mut(&cq.id)
            .ok_or_else(|| RdmaError::InvalidArgument(format!("unknown cq {}", cq.id)))?;
        let to_ack = count.min(entry.unacked_events);
        if to_ack > 0 {
            unsafe { ack_fn(entry.cq, to_ack) };
            entry.unacked_events -= to_ack;
        }
        Ok(())
    }
}

impl RdmaBackend for VerbsBackend {
    fn capabilities(&self) -> &RdmaCapabilities {
        &self.caps
    }

    fn query_gid(&self, port: u8, gid_index: u8) -> Result<[u8; 16], RdmaError> {
        let mut gid = [0u8; 16];
        let rc = unsafe { (self.syms.query_gid)(self.ctx, port, gid_index as c_int, &mut gid) };
        if rc != 0 {
            return Err(RdmaError::Syscall {
                op: "ibv_query_gid",
                errno: rc.abs(),
            });
        }
        Ok(gid)
    }

    fn query_port_lid(&self, port: u8) -> Result<u16, RdmaError> {
        let mut attr = IbvPortAttr::default();
        let rc = unsafe { (self.syms.query_port)(self.ctx, port, &mut attr) };
        if rc != 0 {
            return Err(RdmaError::Syscall {
                op: "ibv_query_port",
                errno: rc.abs(),
            });
        }
        Ok(attr.lid)
    }

    unsafe fn reg_mr(
        &mut self,
        addr: *mut u8,
        len: usize,
        access: u32,
    ) -> Result<MrHandle, RdmaError> {
        let mr = (self.syms.reg_mr)(self.pd, addr.cast::<c_void>(), len, access as c_int);
        if mr.is_null() {
            return Err(RdmaError::Syscall {
                op: "ibv_reg_mr",
                errno: last_errno(),
            });
        }
        let id = self.next_mr_id;
        self.next_mr_id += 1;
        let info = MrInfo {
            addr: addr as u64,
            len,
            lkey: (*mr).lkey,
            rkey: (*mr).rkey,
        };
        self.mrs.insert(id, mr);
        Ok(MrHandle { id, info })
    }

    fn reg_dmabuf_mr(
        &mut self,
        fd: RawFd,
        offset: u64,
        len: usize,
        iova: u64,
        access: u32,
    ) -> Result<MrHandle, RdmaError> {
        let Some(reg_dmabuf) = self.syms.reg_dmabuf_mr else {
            return Err(RdmaError::NotAvailable(
                "ibv_reg_dmabuf_mr symbol not present".into(),
            ));
        };
        let mr = unsafe { reg_dmabuf(self.pd, offset, len, iova, fd, access as c_int) };
        if mr.is_null() {
            return Err(RdmaError::Syscall {
                op: "ibv_reg_dmabuf_mr",
                errno: last_errno(),
            });
        }
        let id = self.next_mr_id;
        self.next_mr_id += 1;
        let info = unsafe {
            MrInfo {
                addr: iova,
                len,
                lkey: (*mr).lkey,
                rkey: (*mr).rkey,
            }
        };
        self.mrs.insert(id, mr);
        Ok(MrHandle { id, info })
    }

    fn dereg_mr(&mut self, mr: MrHandle) -> Result<(), RdmaError> {
        let ptr = *self
            .mrs
            .get(&mr.id)
            .ok_or_else(|| RdmaError::InvalidArgument(format!("unknown mr {}", mr.id)))?;
        let rc = unsafe { (self.syms.dereg_mr)(ptr) };
        if rc != 0 {
            return Err(RdmaError::Syscall {
                op: "ibv_dereg_mr",
                errno: rc.abs(),
            });
        }
        self.mrs.remove(&mr.id);
        Ok(())
    }

    fn create_cq(&mut self, depth: u32, use_comp_channel: bool) -> Result<CqHandle, RdmaError> {
        if depth == 0 || depth > c_int::MAX as u32 {
            return Err(RdmaError::InvalidArgument(format!(
                "cq depth {depth} out of range [1, {}]",
                c_int::MAX
            )));
        }
        let channel = if use_comp_channel {
            let ch = unsafe { (self.syms.create_comp_channel)(self.ctx) };
            if ch.is_null() {
                return Err(RdmaError::Syscall {
                    op: "ibv_create_comp_channel",
                    errno: last_errno(),
                });
            }
            ch
        } else {
            ptr::null_mut()
        };

        let cq = unsafe { (self.syms.create_cq)(self.ctx, depth as c_int, ptr::null_mut(), channel, 0) };
        if cq.is_null() {
            let errno = last_errno();
            if !channel.is_null() {
                unsafe { (self.syms.destroy_comp_channel)(channel) };
            }
            return Err(RdmaError::Syscall {
                op: "ibv_create_cq",
                errno,
            });
        }

        let id = self.next_cq_id;
        self.next_cq_id += 1;
        let actual_depth = unsafe { (*cq).cqe.max(1) as u32 };
        self.cqs.insert(
            id,
            CqEntry {
                cq,
                channel,
                unacked_events: 0,
            },
        );
        Ok(CqHandle {
            id,
            depth: actual_depth,
        })
    }

    fn destroy_cq(&mut self, cq: CqHandle) -> Result<(), RdmaError> {
        let (cq_ptr, channel, unacked) = {
            let entry = self
                .cqs
                .get(&cq.id)
                .ok_or_else(|| RdmaError::InvalidArgument(format!("unknown cq {}", cq.id)))?;
            (entry.cq, entry.channel, entry.unacked_events)
        };
        if unacked > 0 {
            if let Some(ack_fn) = self.syms.ack_cq_events {
                unsafe { ack_fn(cq_ptr, unacked) };
            }
            if let Some(entry) = self.cqs.get_mut(&cq.id) {
                entry.unacked_events = 0;
            }
        }
        let rc = unsafe { (self.syms.destroy_cq)(cq_ptr) };
        if rc != 0 {
            return Err(RdmaError::Syscall {
                op: "ibv_destroy_cq",
                errno: rc.abs(),
            });
        }
        self.cqs.remove(&cq.id);
        if !channel.is_null() {
            unsafe { (self.syms.destroy_comp_channel)(channel) };
        }
        Ok(())
    }

    fn create_qp(
        &mut self,
        send_cq: CqHandle,
        recv_cq: CqHandle,
        cfg: &QpInitConfig,
    ) -> Result<QpHandle, RdmaError> {
        let scq = self
            .cqs
            .get(&send_cq.id)
            .ok_or_else(|| RdmaError::InvalidArgument("unknown send_cq".into()))?
            .cq;
        let rcq = self
            .cqs
            .get(&recv_cq.id)
            .ok_or_else(|| RdmaError::InvalidArgument("unknown recv_cq".into()))?
            .cq;

        let clamped = self.caps.clamp_qp_config(cfg);
        let mut init = IbvQpInitAttr {
            qp_context: ptr::null_mut(),
            send_cq: scq,
            recv_cq: rcq,
            srq: ptr::null_mut(),
            cap: IbvQpCap {
                max_send_wr: clamped.max_send_wr,
                max_recv_wr: clamped.max_recv_wr,
                max_send_sge: clamped.max_send_sge,
                max_recv_sge: clamped.max_recv_sge,
                max_inline_data: clamped.max_inline_data,
            },
            qp_type: IBV_QPT_RC,
            sq_sig_all: 0,
        };
        let qp = unsafe { (self.syms.create_qp)(self.pd, &mut init) };
        if qp.is_null() {
            return Err(RdmaError::Syscall {
                op: "ibv_create_qp",
                errno: last_errno(),
            });
        }

        let id = self.next_qp_id;
        self.next_qp_id += 1;
        let qpn = unsafe { (*qp).qp_num };
        self.qps.insert(id, qp);
        Ok(QpHandle { id, qpn })
    }

    fn modify_qp_init(
        &mut self,
        qp: QpHandle,
        port: u8,
        pkey_index: u16,
        access: u32,
    ) -> Result<(), RdmaError> {
        let qp_ptr = *self
            .qps
            .get(&qp.id)
            .ok_or_else(|| RdmaError::InvalidArgument(format!("unknown qp {}", qp.id)))?;
        let mut attr = IbvQpAttr {
            qp_state: IBV_QPS_INIT,
            pkey_index,
            port_num: port,
            qp_access_flags: access as c_int,
            ..Default::default()
        };
        let mask = IBV_QP_STATE | IBV_QP_PKEY_INDEX | IBV_QP_PORT | IBV_QP_ACCESS_FLAGS;
        let rc = unsafe { (self.syms.modify_qp)(qp_ptr, &mut attr, mask) };
        if rc != 0 {
            return Err(RdmaError::Syscall {
                op: "ibv_modify_qp(INIT)",
                errno: rc.abs(),
            });
        }
        Ok(())
    }

    fn modify_qp_rtr(
        &mut self,
        qp: QpHandle,
        port: u8,
        remote: &RdmaEndpointInfo,
        local_gid_index: u8,
    ) -> Result<(), RdmaError> {
        let qp_ptr = *self
            .qps
            .get(&qp.id)
            .ok_or_else(|| RdmaError::InvalidArgument(format!("unknown qp {}", qp.id)))?;
        let use_grh = remote.transport == RdmaTransport::RoceV2 || remote.lid == 0;
        let mut attr = IbvQpAttr {
            qp_state: IBV_QPS_RTR,
            path_mtu: mtu_to_enum(remote.mtu.min(self.caps.active_mtu)),
            dest_qp_num: remote.qpn,
            rq_psn: remote.psn,
            max_dest_rd_atomic: self.caps.max_rd_atomic.max(1),
            min_rnr_timer: 12,
            ah_attr: IbvAhAttr {
                grh: IbvGlobalRoute {
                    dgid: remote.gid,
                    sgid_index: local_gid_index,
                    hop_limit: 64,
                    ..Default::default()
                },
                dlid: remote.lid,
                is_global: if use_grh { 1 } else { 0 },
                port_num: port,
                ..Default::default()
            },
            ..Default::default()
        };
        let mask = IBV_QP_STATE
            | IBV_QP_AV
            | IBV_QP_PATH_MTU
            | IBV_QP_DEST_QPN
            | IBV_QP_RQ_PSN
            | IBV_QP_MAX_DEST_RD_ATOMIC
            | IBV_QP_MIN_RNR_TIMER;
        let rc = unsafe { (self.syms.modify_qp)(qp_ptr, &mut attr, mask) };
        if rc != 0 {
            return Err(RdmaError::Syscall {
                op: "ibv_modify_qp(RTR)",
                errno: rc.abs(),
            });
        }
        Ok(())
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
        let qp_ptr = *self
            .qps
            .get(&qp.id)
            .ok_or_else(|| RdmaError::InvalidArgument(format!("unknown qp {}", qp.id)))?;
        let mut attr = IbvQpAttr {
            qp_state: IBV_QPS_RTS,
            sq_psn,
            timeout,
            retry_cnt,
            rnr_retry,
            max_rd_atomic: max_rd_atomic.min(self.caps.max_rd_atomic).max(1),
            ..Default::default()
        };
        let mask = IBV_QP_STATE
            | IBV_QP_TIMEOUT
            | IBV_QP_RETRY_CNT
            | IBV_QP_RNR_RETRY
            | IBV_QP_SQ_PSN
            | IBV_QP_MAX_QP_RD_ATOMIC;
        let rc = unsafe { (self.syms.modify_qp)(qp_ptr, &mut attr, mask) };
        if rc != 0 {
            return Err(RdmaError::Syscall {
                op: "ibv_modify_qp(RTS)",
                errno: rc.abs(),
            });
        }
        Ok(())
    }

    fn destroy_qp(&mut self, qp: QpHandle) -> Result<(), RdmaError> {
        let ptr = *self
            .qps
            .get(&qp.id)
            .ok_or_else(|| RdmaError::InvalidArgument(format!("unknown qp {}", qp.id)))?;
        let rc = unsafe { (self.syms.destroy_qp)(ptr) };
        if rc != 0 {
            return Err(RdmaError::Syscall {
                op: "ibv_destroy_qp",
                errno: rc.abs(),
            });
        }
        self.qps.remove(&qp.id);
        Ok(())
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
        let cq_ptr = self
            .cqs
            .get(&cq.id)
            .ok_or_else(|| RdmaError::InvalidArgument(format!("unknown cq {}", cq.id)))?
            .cq;
        let poll_cq = unsafe { (*self.ctx).ops.poll_cq }
            .ok_or_else(|| RdmaError::NotAvailable("ctx.ops.poll_cq is null".into()))?;

        out.clear();
        if max_entries == 0 {
            return Ok(0);
        }

        let mut total = 0usize;
        while total < max_entries {
            let want = (max_entries - total).min(self.wc_scratch.len());
            let n = unsafe { poll_cq(cq_ptr, want as c_int, self.wc_scratch.as_mut_ptr()) };
            if n < 0 {
                if total > 0 {
                    return Ok(total);
                }
                return Err(RdmaError::Syscall {
                    op: "ibv_poll_cq",
                    errno: last_errno(),
                });
            }
            let n = n as usize;
            for raw in &self.wc_scratch[..n] {
                out.push(WorkCompletion {
                    wr_id: raw.wr_id,
                    status: WcStatus::from_raw(raw.status),
                    opcode: raw.opcode as u32,
                    byte_len: raw.byte_len,
                    qp_num: raw.qp_num,
                });
            }
            total += n;
            if n < want {
                break;
            }
        }
        Ok(total)
    }

    fn req_notify_cq(&mut self, cq: CqHandle, solicited_only: bool) -> Result<(), RdmaError> {
        let cq_ptr = self
            .cqs
            .get(&cq.id)
            .ok_or_else(|| RdmaError::InvalidArgument(format!("unknown cq {}", cq.id)))?
            .cq;
        let req_notify = unsafe { (*self.ctx).ops.req_notify_cq }
            .ok_or_else(|| RdmaError::NotAvailable("ctx.ops.req_notify_cq is null".into()))?;
        let rc = unsafe { req_notify(cq_ptr, if solicited_only { 1 } else { 0 }) };
        if rc != 0 {
            return Err(RdmaError::Syscall {
                op: "ibv_req_notify_cq",
                errno: rc.abs(),
            });
        }
        Ok(())
    }

    fn comp_channel_fd(&self, cq: CqHandle) -> Option<RawFd> {
        self.cqs.get(&cq.id).and_then(|entry| {
            if entry.channel.is_null() {
                None
            } else {
                Some(unsafe { (*entry.channel).fd })
            }
        })
    }
}

impl Drop for VerbsBackend {
    fn drop(&mut self) {
        unsafe {
            for (_, qp) in self.qps.drain() {
                (self.syms.destroy_qp)(qp);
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
            for (_, mr) in self.mrs.drain() {
                (self.syms.dereg_mr)(mr);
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
