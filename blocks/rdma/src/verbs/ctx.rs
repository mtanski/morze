//! Device context open, capability queries, and memory region lifecycle for `VerbsBackend`.

use std::collections::HashMap;
use std::ffi::{CStr, CString};
use std::os::raw::{c_int, c_void};
use std::os::unix::io::RawFd;
use std::ptr;

use super::{
    enum_to_mtu, last_errno, verb_errno_direct, verb_errno_from_ret, IbvDevice, IbvDeviceAttr,
    IbvPortAttr, IbvWc, MrEntry, VerbsBackend, VerbsSyms, ERRNO_EBUSY,
};
use crate::{MrHandle, MrInfo, RdmaCapabilities, RdmaError};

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
                errno: verb_errno_direct(rc),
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
                errno: verb_errno_direct(rc),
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
            lkey_to_mr: HashMap::new(),
            cqs: HashMap::new(),
            qps: HashMap::new(),
            qpn_to_qp_id: HashMap::new(),
            wc_scratch: vec![IbvWc::default(); 64],
        })
    }

    /// Query the current in-flight WR reference count for `mr`.
    pub fn mr_in_flight(&self, mr: MrHandle) -> Option<usize> {
        self.mrs.get(&mr.id).map(|e| e.in_flight)
    }

    pub(crate) fn query_gid_impl(&self, port: u8, gid_index: u8) -> Result<[u8; 16], RdmaError> {
        let mut gid = [0u8; 16];
        let rc = unsafe { (self.syms.query_gid)(self.ctx, port, gid_index as c_int, &mut gid) };
        if rc != 0 {
            return Err(RdmaError::Syscall {
                op: "ibv_query_gid",
                errno: verb_errno_from_ret(rc),
            });
        }
        Ok(gid)
    }

    pub(crate) fn query_port_lid_impl(&self, port: u8) -> Result<u16, RdmaError> {
        let mut attr = IbvPortAttr::default();
        let rc = unsafe { (self.syms.query_port)(self.ctx, port, &mut attr) };
        if rc != 0 {
            return Err(RdmaError::Syscall {
                op: "ibv_query_port",
                errno: verb_errno_direct(rc),
            });
        }
        Ok(attr.lid)
    }

    pub(crate) unsafe fn reg_mr_impl(
        &mut self,
        addr: *mut u8,
        len: usize,
        access: u32,
    ) -> Result<MrHandle, RdmaError> {
        if addr.is_null() || len == 0 {
            return Err(RdmaError::InvalidArgument(
                "MR addr must be non-null and len > 0".into(),
            ));
        }
        let mr = (self.syms.reg_mr)(self.pd, addr.cast::<c_void>(), len, access as c_int);
        if mr.is_null() {
            return Err(RdmaError::Syscall {
                op: "ibv_reg_mr",
                errno: last_errno(),
            });
        }
        let id = self.next_mr_id;
        self.next_mr_id += 1;
        let lkey = (*mr).lkey;
        let rkey = (*mr).rkey;
        let info = MrInfo {
            addr: addr as u64,
            len,
            lkey,
            rkey,
        };
        self.lkey_to_mr.insert(lkey, id);
        self.mrs.insert(
            id,
            MrEntry {
                mr,
                lkey,
                in_flight: 0,
            },
        );
        Ok(MrHandle { id, info })
    }

    pub(crate) fn reg_dmabuf_mr_impl(
        &mut self,
        fd: RawFd,
        offset: u64,
        len: usize,
        iova: u64,
        access: u32,
    ) -> Result<MrHandle, RdmaError> {
        if fd < 0 || len == 0 {
            return Err(RdmaError::InvalidArgument(
                "dmabuf fd must be >= 0 and len > 0".into(),
            ));
        }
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
        let (lkey, rkey) = unsafe { ((*mr).lkey, (*mr).rkey) };
        let info = MrInfo {
            addr: iova,
            len,
            lkey,
            rkey,
        };
        self.lkey_to_mr.insert(lkey, id);
        self.mrs.insert(
            id,
            MrEntry {
                mr,
                lkey,
                in_flight: 0,
            },
        );
        Ok(MrHandle { id, info })
    }

    pub(crate) fn dereg_mr_impl(&mut self, mr: MrHandle) -> Result<(), RdmaError> {
        let (ptr, lkey, in_flight) = {
            let entry = self
                .mrs
                .get(&mr.id)
                .ok_or_else(|| RdmaError::InvalidArgument(format!("unknown mr {}", mr.id)))?;
            (entry.mr, entry.lkey, entry.in_flight)
        };
        if in_flight > 0 {
            return Err(RdmaError::MrBusy {
                mr_id: mr.id,
                in_flight,
            });
        }
        let rc = unsafe { (self.syms.dereg_mr)(ptr) };
        if rc != 0 {
            let errno = verb_errno_direct(rc);
            if errno == ERRNO_EBUSY {
                return Err(RdmaError::MrBusy {
                    mr_id: mr.id,
                    in_flight: 0,
                });
            }
            return Err(RdmaError::Syscall {
                op: "ibv_dereg_mr",
                errno,
            });
        }
        self.mrs.remove(&mr.id);
        self.lkey_to_mr.remove(&lkey);
        Ok(())
    }
}
