//! Packed Cap'n Proto helpers for single [`FileExtent`] records and
//! extent-free [`Inode`] headers in [`super::LsmMetadataStore`].

use crate::model::{FileExtent, FsError, Inode};

pub(crate) fn encode_extent_packed(ext: &FileExtent) -> Result<Vec<u8>, FsError> {
    let mut msg = capnp::message::Builder::new_default();
    {
        let root = msg.init_root::<morze_lfs_proto::lfs_disk_capnp::file_extent::Builder<'_>>();
        morze_lfs_proto::disk_codec::write_file_extent(ext, root);
    }
    morze_lfs_proto::disk_codec::encode_packed(&msg).map_err(FsError::Corrupt)
}

pub(crate) fn decode_extent_packed(bytes: &[u8]) -> Result<FileExtent, FsError> {
    let reader = morze_lfs_proto::disk_codec::read_packed(bytes).map_err(FsError::Corrupt)?;
    let root = reader
        .get_root::<morze_lfs_proto::lfs_disk_capnp::file_extent::Reader<'_>>()
        .map_err(|e| FsError::Corrupt(e.to_string()))?;
    morze_lfs_proto::disk_codec::read_file_extent(root).map_err(FsError::Corrupt)
}

pub(crate) fn encode_inode_header(inode: &Inode) -> Result<Vec<u8>, FsError> {
    let header = Inode {
        id: inode.id,
        parent: inode.parent,
        kind: inode.kind,
        meta: inode.meta.clone(),
        settings: inode.settings.clone(),
        extents: Vec::new(),
        nlink: inode.nlink,
    };
    morze_lfs_proto::disk_codec::encode_inode_packed(&header)
        .map_err(|e| FsError::Corrupt(format!("encode inode {}: {e}", inode.id)))
}

#[cfg(test)]
mod tests {
    use super::*;
    use cnode::ProtectionSpec;

    use crate::lsm_store::{
        decode_extent_key, extent_key, format_protection_spec, parse_protection_spec,
    };
    use crate::model::{FsProtectionSpec, InodeMeta};

    #[test]
    fn parse_and_format_ulrc_protection_spec() {
        let p1 = parse_protection_spec("ulrc:24:3:3").expect("parse ulrc default stripe_unit");
        assert_eq!(
            p1,
            ProtectionSpec::UniformLrc {
                k: 24,
                l: 3,
                g: 3,
                stripe_unit: 4096,
            }
        );
        assert_eq!(format_protection_spec(&p1), "ulrc:24:3:3:4096");

        let p2 = parse_protection_spec("ulrc:16:2:3:65536").expect("parse ulrc custom stripe_unit");
        assert_eq!(
            p2,
            ProtectionSpec::UniformLrc {
                k: 16,
                l: 2,
                g: 3,
                stripe_unit: 65536,
            }
        );
        assert_eq!(format_protection_spec(&p2), "ulrc:16:2:3:65536");
        assert!(parse_protection_spec("ulrc:16:1:3").is_err());
    }

    #[test]
    fn extent_key_roundtrip_and_ordering() {
        let k0 = extent_key(42, 0);
        let k1 = extent_key(42, 1);
        let k2 = extent_key(42, 256);
        assert!(k0 < k1 && k1 < k2);
        assert_eq!(decode_extent_key(&k0), Some((42, 0)));
        assert_eq!(decode_extent_key(&k2), Some((42, 256)));
        assert!(encode_inode_header(&Inode::new_file(
            42,
            1,
            InodeMeta::new(0, 0, 0o644, 1),
            None
        ))
        .is_ok());
        let ext = FileExtent {
            file_offset: 0,
            len: 4096,
            pool_id: 2,
            chunk_id: 99,
            chunk_offset: 0,
            protection: FsProtectionSpec::default_r3(),
            sealed: true,
            shared: true,
        };
        let enc = encode_extent_packed(&ext).unwrap();
        assert_eq!(decode_extent_packed(&enc).unwrap(), ext);
    }
}
