#![allow(
    dead_code,
    non_camel_case_types,
    non_snake_case,
    unused_extern_crates,
    clippy::type_complexity
)]
#[rustfmt::skip]
extern crate alloc;
#[rustfmt::skip]
#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[cfg_attr(
    feature = "datom",
    derive(datom_codec::Datomizable, datom_codec::Compositional)
)]
#[rkyv(derive(PartialEq, Eq, PartialOrd, Ord))]
pub struct ComponentName(pub alloc::string::String);
#[cfg(feature = "datom")]
#[rustfmt::skip]
impl datom_codec::Keying for ComponentName {
    fn as_word(&self) -> &str {
        datom_codec::Keying::as_word(&self.0)
    }
    fn from_word(word: &str) -> Self {
        Self(datom_codec::Keying::from_word(word))
    }
}
#[rustfmt::skip]
#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[cfg_attr(
    feature = "datom",
    derive(datom_codec::Datomizable, datom_codec::Compositional)
)]
#[rkyv(derive(PartialEq, Eq, PartialOrd, Ord))]
pub struct ComponentTitle(pub alloc::string::String);
#[cfg(feature = "datom")]
#[rustfmt::skip]
impl datom_codec::Keying for ComponentTitle {
    fn as_word(&self) -> &str {
        datom_codec::Keying::as_word(&self.0)
    }
    fn from_word(word: &str) -> Self {
        Self(datom_codec::Keying::from_word(word))
    }
}
#[rustfmt::skip]
#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[cfg_attr(
    feature = "datom",
    derive(datom_codec::Datomizable, datom_codec::Compositional)
)]
#[rkyv(derive(PartialEq, Eq, PartialOrd, Ord))]
pub struct PublicNexusSocket(pub alloc::string::String);
#[cfg(feature = "datom")]
#[rustfmt::skip]
impl datom_codec::Keying for PublicNexusSocket {
    fn as_word(&self) -> &str {
        datom_codec::Keying::as_word(&self.0)
    }
    fn from_word(word: &str) -> Self {
        Self(datom_codec::Keying::from_word(word))
    }
}
#[rustfmt::skip]
#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[cfg_attr(
    feature = "datom",
    derive(datom_codec::Datomizable, datom_codec::Compositional)
)]
#[rkyv(derive(PartialEq, Eq, PartialOrd, Ord))]
pub struct MetaNexusSocket(pub alloc::string::String);
#[cfg(feature = "datom")]
#[rustfmt::skip]
impl datom_codec::Keying for MetaNexusSocket {
    fn as_word(&self) -> &str {
        datom_codec::Keying::as_word(&self.0)
    }
    fn from_word(word: &str) -> Self {
        Self(datom_codec::Keying::from_word(word))
    }
}
#[rustfmt::skip]
#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[cfg_attr(
    feature = "datom",
    derive(datom_codec::Datomizable, datom_codec::Compositional)
)]
#[rkyv(derive(PartialEq, Eq, PartialOrd, Ord))]
pub struct PublicTranslatorSocket(pub alloc::string::String);
#[cfg(feature = "datom")]
#[rustfmt::skip]
impl datom_codec::Keying for PublicTranslatorSocket {
    fn as_word(&self) -> &str {
        datom_codec::Keying::as_word(&self.0)
    }
    fn from_word(word: &str) -> Self {
        Self(datom_codec::Keying::from_word(word))
    }
}
#[rustfmt::skip]
#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[cfg_attr(
    feature = "datom",
    derive(datom_codec::Datomizable, datom_codec::Compositional)
)]
#[rkyv(derive(PartialEq, Eq, PartialOrd, Ord))]
pub struct MetaTranslatorSocket(pub alloc::string::String);
#[cfg(feature = "datom")]
#[rustfmt::skip]
impl datom_codec::Keying for MetaTranslatorSocket {
    fn as_word(&self) -> &str {
        datom_codec::Keying::as_word(&self.0)
    }
    fn from_word(word: &str) -> Self {
        Self(datom_codec::Keying::from_word(word))
    }
}
#[rustfmt::skip]
#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Clone, Debug, PartialEq, Eq, Hash)]
#[cfg_attr(
    feature = "datom",
    derive(datom_codec::Datomizable, datom_codec::Compositional)
)]
pub struct SocketNames {
    pub public_nexus_socket: PublicNexusSocket,
    pub meta_nexus_socket: MetaNexusSocket,
    pub public_translator_socket: PublicTranslatorSocket,
    pub meta_translator_socket: MetaTranslatorSocket,
}
#[rustfmt::skip]
#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[cfg_attr(
    feature = "datom",
    derive(datom_codec::Datomizable, datom_codec::Compositional)
)]
#[rkyv(derive(PartialEq, Eq, PartialOrd, Ord))]
pub struct MemoryFile(pub alloc::string::String);
#[cfg(feature = "datom")]
#[rustfmt::skip]
impl datom_codec::Keying for MemoryFile {
    fn as_word(&self) -> &str {
        datom_codec::Keying::as_word(&self.0)
    }
    fn from_word(word: &str) -> Self {
        Self(datom_codec::Keying::from_word(word))
    }
}
#[rustfmt::skip]
#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[cfg_attr(
    feature = "datom",
    derive(datom_codec::Datomizable, datom_codec::Compositional)
)]
#[rkyv(derive(PartialEq, Eq, PartialOrd, Ord))]
pub struct MatrixFile(pub alloc::string::String);
#[cfg(feature = "datom")]
#[rustfmt::skip]
impl datom_codec::Keying for MatrixFile {
    fn as_word(&self) -> &str {
        datom_codec::Keying::as_word(&self.0)
    }
    fn from_word(word: &str) -> Self {
        Self(datom_codec::Keying::from_word(word))
    }
}
#[rustfmt::skip]
#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Clone, Debug, PartialEq, Eq, Hash)]
#[cfg_attr(
    feature = "datom",
    derive(datom_codec::Datomizable, datom_codec::Compositional)
)]
pub enum Lane {
    PublicText,
    MetaText,
    EmissionSignal,
}
#[rustfmt::skip]
#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Clone, Debug, PartialEq, Eq, Hash)]
#[cfg_attr(
    feature = "datom",
    derive(datom_codec::Datomizable, datom_codec::Compositional)
)]
pub enum Kind {
    Request,
    Answered,
    Failed,
    Ended,
}
#[rustfmt::skip]
#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[cfg_attr(
    feature = "datom",
    derive(datom_codec::Datomizable, datom_codec::Compositional)
)]
pub struct FrameDeadline(pub i64);
#[rustfmt::skip]
#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[cfg_attr(
    feature = "datom",
    derive(datom_codec::Datomizable, datom_codec::Compositional)
)]
pub struct RetryDelay(pub i64);
#[rustfmt::skip]
#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Clone, Debug, PartialEq, Eq, Hash)]
#[cfg_attr(
    feature = "datom",
    derive(datom_codec::Datomizable, datom_codec::Compositional)
)]
pub struct Admission {
    pub frame_deadline: FrameDeadline,
    pub retry_delay: RetryDelay,
}
#[rustfmt::skip]
#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Clone, Debug, PartialEq, Eq, Hash)]
#[cfg_attr(
    feature = "datom",
    derive(datom_codec::Datomizable, datom_codec::Compositional)
)]
pub enum Unasked {
    EndedBeforeGreeting,
    AnsweredBeforeGreeting,
    ClosedBeforeGreeting,
    GreetedAgain,
    ClosedBeforeEnd,
}
#[rustfmt::skip]
#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Clone, Debug, PartialEq, Eq, Hash)]
#[cfg_attr(
    feature = "datom",
    derive(datom_codec::Datomizable, datom_codec::Compositional)
)]
pub struct Opened {}
#[rustfmt::skip]
pub trait Named {
    fn name() -> ComponentName;
    fn title() -> ComponentTitle;
}
#[rustfmt::skip]
pub trait SocketNaming {
    fn socket_names(&self) -> SocketNames;
}
#[rustfmt::skip]
pub trait MemoryNaming {
    fn memory_file(&self) -> MemoryFile;
}
#[rustfmt::skip]
pub trait MatrixNaming {
    fn matrix_file(&self) -> MatrixFile;
}
#[rustfmt::skip]
pub trait PeerCalling {
    fn peer_caller(
        &self,
    ) -> core::result::Result<shared_translator::Caller, crate::lane::TransportError>;
}
#[rustfmt::skip]
pub trait MemoryPlacing {
    fn memory_path(&self, input: ComponentName) -> std::path::PathBuf;
}
#[rustfmt::skip]
pub trait MatrixPlacing {
    fn matrix_path(&self, input: ComponentName) -> std::path::PathBuf;
}
#[rustfmt::skip]
pub trait PeerPlacing {
    fn peer_socket_path(&self, input: ComponentName) -> std::path::PathBuf;
}
#[rustfmt::skip]
pub trait EndingFrameReading {
    fn read_frame_or_end<N: std::convert::Into<signal::FrameCapacity>>(
        &mut self,
        input: N,
    ) -> core::result::Result<
        core::option::Option<signal::FrameBody>,
        signal::FrameError,
    >;
}
#[rustfmt::skip]
pub trait IdleFrameReading {
    fn read_frame_after_idle<
        N: std::convert::Into<std::time::Duration>,
        O: std::convert::Into<signal::FrameCapacity>,
    >(
        &self,
        input_0: N,
        input_1: O,
    ) -> core::result::Result<
        core::option::Option<signal::FrameBody>,
        signal::FrameError,
    >;
}
#[rustfmt::skip]
pub trait Textual {
    fn text(
        &self,
    ) -> core::result::Result<alloc::string::String, crate::lane::TransportError>;
}
#[rustfmt::skip]
pub trait LaneReading {
    fn read_lane_frame<N: std::convert::Into<core::primitive::usize>>(
        &mut self,
        input: N,
    ) -> core::result::Result<crate::lane::Frame, crate::lane::TransportError>;
}
#[rustfmt::skip]
pub trait IdleLaneReading {
    fn read_lane_frame_after_idle<
        N: std::convert::Into<std::time::Duration>,
        O: std::convert::Into<core::primitive::usize>,
    >(
        input_0: Self,
        input_1: N,
        input_2: O,
    ) -> core::result::Result<
        core::option::Option<crate::lane::Frame>,
        crate::lane::TransportError,
    >
    where
        Self: Sized;
}
#[rustfmt::skip]
const _: () = {
    fn assert_componentname_socketnaming<T: SocketNaming>() {}
    let _ = assert_componentname_socketnaming::<ComponentName>;
    fn assert_componentname_memorynaming<T: MemoryNaming>() {}
    let _ = assert_componentname_memorynaming::<ComponentName>;
    fn assert_componentname_matrixnaming<T: MatrixNaming>() {}
    let _ = assert_componentname_matrixnaming::<ComponentName>;
};
#[rustfmt::skip]
impl ::signal::Contracted for ComponentName {
    const CONTRACT_DIGEST: ::signal::ContractDigest = ::signal::Handshake::composed(
        ::signal::ContractDigest(3675577143541616127i64),
        &[],
    );
}
#[rustfmt::skip]
impl ::signal::Contracted for ComponentTitle {
    const CONTRACT_DIGEST: ::signal::ContractDigest = ::signal::Handshake::composed(
        ::signal::ContractDigest(3913019446467502686i64),
        &[],
    );
}
#[rustfmt::skip]
impl ::signal::Contracted for PublicNexusSocket {
    const CONTRACT_DIGEST: ::signal::ContractDigest = ::signal::Handshake::composed(
        ::signal::ContractDigest(-8268386249551300722i64),
        &[],
    );
}
#[rustfmt::skip]
impl ::signal::Contracted for MetaNexusSocket {
    const CONTRACT_DIGEST: ::signal::ContractDigest = ::signal::Handshake::composed(
        ::signal::ContractDigest(2157524767640969686i64),
        &[],
    );
}
#[rustfmt::skip]
impl ::signal::Contracted for PublicTranslatorSocket {
    const CONTRACT_DIGEST: ::signal::ContractDigest = ::signal::Handshake::composed(
        ::signal::ContractDigest(8500722829909541331i64),
        &[],
    );
}
#[rustfmt::skip]
impl ::signal::Contracted for MetaTranslatorSocket {
    const CONTRACT_DIGEST: ::signal::ContractDigest = ::signal::Handshake::composed(
        ::signal::ContractDigest(2779883980116344219i64),
        &[],
    );
}
#[rustfmt::skip]
impl ::signal::Contracted for SocketNames {
    const CONTRACT_DIGEST: ::signal::ContractDigest = ::signal::Handshake::composed(
        ::signal::ContractDigest(7081558027893917677i64),
        &[
            <PublicNexusSocket as ::signal::Contracted>::CONTRACT_DIGEST,
            <MetaNexusSocket as ::signal::Contracted>::CONTRACT_DIGEST,
            <PublicTranslatorSocket as ::signal::Contracted>::CONTRACT_DIGEST,
            <MetaTranslatorSocket as ::signal::Contracted>::CONTRACT_DIGEST,
        ],
    );
}
#[rustfmt::skip]
impl ::signal::Contracted for MemoryFile {
    const CONTRACT_DIGEST: ::signal::ContractDigest = ::signal::Handshake::composed(
        ::signal::ContractDigest(-2826512736506549744i64),
        &[],
    );
}
#[rustfmt::skip]
impl ::signal::Contracted for MatrixFile {
    const CONTRACT_DIGEST: ::signal::ContractDigest = ::signal::Handshake::composed(
        ::signal::ContractDigest(6203310015640858342i64),
        &[],
    );
}
#[rustfmt::skip]
impl ::signal::Contracted for Lane {
    const CONTRACT_DIGEST: ::signal::ContractDigest = ::signal::Handshake::composed(
        ::signal::ContractDigest(-6812459823411125559i64),
        &[],
    );
}
#[rustfmt::skip]
impl ::signal::Contracted for Kind {
    const CONTRACT_DIGEST: ::signal::ContractDigest = ::signal::Handshake::composed(
        ::signal::ContractDigest(7914291666017110327i64),
        &[],
    );
}
#[rustfmt::skip]
impl ::signal::Contracted for FrameDeadline {
    const CONTRACT_DIGEST: ::signal::ContractDigest = ::signal::Handshake::composed(
        ::signal::ContractDigest(-2195334945785095285i64),
        &[],
    );
}
#[rustfmt::skip]
impl ::signal::Contracted for RetryDelay {
    const CONTRACT_DIGEST: ::signal::ContractDigest = ::signal::Handshake::composed(
        ::signal::ContractDigest(8739919653069353473i64),
        &[],
    );
}
#[rustfmt::skip]
impl ::signal::Contracted for Admission {
    const CONTRACT_DIGEST: ::signal::ContractDigest = ::signal::Handshake::composed(
        ::signal::ContractDigest(-480393649253462977i64),
        &[
            <FrameDeadline as ::signal::Contracted>::CONTRACT_DIGEST,
            <RetryDelay as ::signal::Contracted>::CONTRACT_DIGEST,
        ],
    );
}
#[rustfmt::skip]
impl ::signal::Contracted for Unasked {
    const CONTRACT_DIGEST: ::signal::ContractDigest = ::signal::Handshake::composed(
        ::signal::ContractDigest(-4945518804704840916i64),
        &[],
    );
}
#[rustfmt::skip]
impl ::signal::Contracted for Opened {
    const CONTRACT_DIGEST: ::signal::ContractDigest = ::signal::Handshake::composed(
        ::signal::ContractDigest(3725755749171009823i64),
        &[],
    );
}
