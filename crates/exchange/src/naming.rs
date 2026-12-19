//! A Nexus's sockets, its Memory and its Matrix are named after the Nexus.

use crate::generated::{
    ComponentName, MatrixFile, MatrixNaming, MemoryFile, MemoryNaming, MetaNexusSocket,
    MetaTranslatorSocket, PublicNexusSocket, PublicTranslatorSocket, SocketNames, SocketNaming,
};

impl SocketNaming for ComponentName {
    /// `<name>.sock` and `<name>-meta.sock` are the Nexus's own;
    /// `<name>-translator.sock` and `<name>-meta-translator.sock` its
    /// translator's.
    fn socket_names(&self) -> SocketNames {
        let name = &self.0;
        SocketNames {
            public_nexus_socket: PublicNexusSocket(format!("{name}.sock")),
            meta_nexus_socket: MetaNexusSocket(format!("{name}-meta.sock")),
            public_translator_socket: PublicTranslatorSocket(format!("{name}-translator.sock")),
            meta_translator_socket: MetaTranslatorSocket(format!("{name}-meta-translator.sock")),
        }
    }
}

impl MemoryNaming for ComponentName {
    /// `<name>.memory`, the file a Nexus keeps its Memory in.
    fn memory_file(&self) -> MemoryFile {
        MemoryFile(format!("{}.memory", self.0))
    }
}

impl MatrixNaming for ComponentName {
    /// `<name>-matrix.signal`, the one signal file a Nexus keeps its Matrix
    /// in. What follows the name is written here once, for every Nexus.
    fn matrix_file(&self) -> MatrixFile {
        MatrixFile(format!("{}-matrix.signal", self.0))
    }
}
