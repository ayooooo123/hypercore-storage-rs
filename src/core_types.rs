//! Manifests and tree nodes, as encoded by `hypercore/lib/messages.js`. They
//! are both stored and sent to peers, so `hypercore-rs` re-exports them.

use compact_encoding::{
    Bytes, Codec, Error, Reader, Result, Writer, array_len, buffer_len, uint_len,
};

const MANIFEST_PATCH: u64 = 1;
const MANIFEST_PROLOGUE: u64 = 2;
const MANIFEST_LINKED: u64 = 4;
const MANIFEST_USER_DATA: u64 = 8;

/// Tree hash function. Only `blake2b` (id 0) exists.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum HashAlgo {
    #[default]
    Blake2b,
}

impl Codec for HashAlgo {
    fn encoded_len(&self) -> usize {
        1
    }
    fn encode(&self, w: &mut Writer) {
        w.uint(0)
    }
    fn decode(r: &mut Reader) -> Result<Self> {
        match r.uint()? {
            0 => Ok(HashAlgo::Blake2b),
            n => Err(Error::Invalid("Unknown hash id", n)),
        }
    }
}

/// Signature scheme. Only `ed25519` (id 0) exists.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum SignatureAlgo {
    #[default]
    Ed25519,
}

impl Codec for SignatureAlgo {
    fn encoded_len(&self) -> usize {
        1
    }
    fn encode(&self, w: &mut Writer) {
        w.uint(0)
    }
    fn decode(r: &mut Reader) -> Result<Self> {
        match r.uint()? {
            0 => Ok(SignatureAlgo::Ed25519),
            n => Err(Error::Invalid("Unknown signature id", n)),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Signer {
    pub signature: SignatureAlgo,
    pub namespace: [u8; 32],
    pub public_key: [u8; 32],
}

impl Codec for Signer {
    fn encoded_len(&self) -> usize {
        1 + 32 + 32
    }
    fn encode(&self, w: &mut Writer) {
        self.signature.encode(w);
        w.raw(&self.namespace);
        w.raw(&self.public_key);
    }
    fn decode(r: &mut Reader) -> Result<Self> {
        Ok(Self {
            signature: Codec::decode(r)?,
            namespace: r.fixed()?,
            public_key: r.fixed()?,
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Prologue {
    pub hash: [u8; 32],
    pub length: u64,
}

impl Codec for Prologue {
    fn encoded_len(&self) -> usize {
        32 + uint_len(self.length)
    }
    fn encode(&self, w: &mut Writer) {
        w.raw(&self.hash);
        w.uint(self.length);
    }
    fn decode(r: &mut Reader) -> Result<Self> {
        Ok(Self {
            hash: r.fixed()?,
            length: r.uint()?,
        })
    }
}

/// A core manifest. `version == 0` uses the compact legacy layout.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Manifest {
    pub version: u64,
    pub hash: HashAlgo,
    pub allow_patch: bool,
    pub quorum: u64,
    pub signers: Vec<Signer>,
    pub prologue: Option<Prologue>,
    pub linked: Option<Vec<[u8; 32]>>,
    pub user_data: Option<Bytes>,
}

impl Manifest {
    fn v0_prologue_only(&self) -> Option<&Prologue> {
        self.prologue.as_ref().filter(|_| self.signers.is_empty())
    }

    fn v0_single_signer(&self) -> bool {
        self.quorum == 1 && self.signers.len() == 1 && !self.allow_patch
    }
}

impl Codec for Manifest {
    fn encoded_len(&self) -> usize {
        // version, hash, type/flags are all single-byte uints
        if self.version == 0 {
            return 3 + if self.v0_prologue_only().is_some() {
                32
            } else if self.v0_single_signer() {
                self.signers[0].encoded_len()
            } else {
                1 + uint_len(self.quorum) + array_len(&self.signers)
            };
        }
        3 + uint_len(self.quorum)
            + array_len(&self.signers)
            + self.prologue.as_ref().map_or(0, Codec::encoded_len)
            + self.linked.as_ref().map_or(0, |l| array_len(l))
            + self.user_data.as_ref().map_or(0, |u| buffer_len(u.len()))
    }

    fn encode(&self, w: &mut Writer) {
        w.uint(self.version);
        if self.version == 0 {
            self.hash.encode(w);
            if let Some(p) = self.v0_prologue_only() {
                w.uint(0);
                w.raw(&p.hash);
            } else if self.v0_single_signer() {
                w.uint(1);
                self.signers[0].encode(w);
            } else {
                w.uint(2);
                w.uint(self.allow_patch as u64);
                w.uint(self.quorum);
                w.array(&self.signers);
            }
            return;
        }
        let flags = if self.allow_patch { MANIFEST_PATCH } else { 0 }
            | if self.prologue.is_some() {
                MANIFEST_PROLOGUE
            } else {
                0
            }
            | if self.linked.is_some() {
                MANIFEST_LINKED
            } else {
                0
            }
            | if self.user_data.is_some() {
                MANIFEST_USER_DATA
            } else {
                0
            };
        w.uint(flags);
        self.hash.encode(w);
        w.uint(self.quorum);
        w.array(&self.signers);
        if let Some(p) = &self.prologue {
            p.encode(w)
        }
        if let Some(l) = &self.linked {
            w.array(l)
        }
        if let Some(u) = &self.user_data {
            w.buffer(u)
        }
    }

    fn decode(r: &mut Reader) -> Result<Self> {
        let version = r.uint()?;
        if version == 0 {
            let hash = Codec::decode(r)?;
            let base = Self {
                version: 0,
                hash,
                allow_patch: false,
                quorum: 0,
                signers: vec![],
                prologue: None,
                linked: None,
                user_data: None,
            };
            return match r.uint()? {
                0 => Ok(Self {
                    prologue: Some(Prologue {
                        hash: r.fixed()?,
                        length: 0,
                    }),
                    ..base
                }),
                1 => Ok(Self {
                    quorum: 1,
                    signers: vec![Codec::decode(r)?],
                    ..base
                }),
                2 => {
                    let flags = r.uint()?;
                    Ok(Self {
                        allow_patch: flags & 1 != 0,
                        quorum: r.uint()?,
                        signers: r.array()?,
                        ..base
                    })
                }
                t => Err(Error::Invalid("Unknown type", t)),
            };
        }
        if version > 3 {
            return Err(Error::Invalid("Unknown version", version));
        }
        let flags = r.uint()?;
        Ok(Self {
            version,
            hash: Codec::decode(r)?,
            quorum: r.uint()?,
            signers: r.array()?,
            allow_patch: flags & MANIFEST_PATCH != 0,
            prologue: if flags & MANIFEST_PROLOGUE != 0 {
                Some(Codec::decode(r)?)
            } else {
                None
            },
            linked: if flags & MANIFEST_LINKED != 0 {
                Some(r.array()?)
            } else {
                None
            },
            user_data: if flags & MANIFEST_USER_DATA != 0 {
                Some(r.buffer()?)
            } else {
                None
            },
        })
    }
}

/// A merkle tree node.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Node {
    pub index: u64,
    pub size: u64,
    pub hash: [u8; 32],
}

impl Codec for Node {
    fn encoded_len(&self) -> usize {
        uint_len(self.index) + uint_len(self.size) + 32
    }
    fn encode(&self, w: &mut Writer) {
        w.uint(self.index);
        w.uint(self.size);
        w.raw(&self.hash);
    }
    fn decode(r: &mut Reader) -> Result<Self> {
        Ok(Self {
            index: r.uint()?,
            size: r.uint()?,
            hash: r.fixed()?,
        })
    }
}
