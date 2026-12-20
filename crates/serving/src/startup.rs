//! A Nexus restores its typed Matrix from the bootstrap's place before it
//! can bind its sockets.

use std::fmt;
use std::io;
use std::marker::PhantomData;
use std::path::PathBuf;

use nexus_exchange::{MatrixKeeper, MatrixPlacing, Named, UnixAdmission};
use signal::{Contracted, Restorable, Signal, SignalFileRefusal};

use crate::{Bootstrap, Bootstrapped, Listeners};

/// The startup Matrix could not be restored from this file.
#[derive(Debug)]
pub struct MatrixReadRefusal {
    pub path: PathBuf,
    pub refusal: SignalFileRefusal,
}

impl fmt::Display for MatrixReadRefusal {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "{}: {}", self.path.display(), self.refusal)
    }
}

impl std::error::Error for MatrixReadRefusal {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(&self.refusal)
    }
}

/// The Matrix restored at startup, with the bootstrap's reply still owed.
#[must_use = "startup binds and reports readiness only after restoring the Matrix"]
pub struct MatrixStartup<Component, Matrix> {
    startup: Bootstrapped<Bootstrap>,
    matrix: Matrix,
    keeper: MatrixKeeper,
    component: PhantomData<fn() -> Component>,
}

/// A Nexus's bound sockets, restored Matrix and the file that holds it.
pub struct ListeningNexus<Component, Matrix> {
    pub listeners: Listeners<Component>,
    pub matrix: Matrix,
    pub keeper: MatrixKeeper,
}

impl Bootstrapped<Bootstrap> {
    /// Discards the staged Matrix and reads only the final Matrix from the
    /// bootstrap's state directory. A read refusal is returned for the child
    /// to report before it ends, without binding or replying.
    pub fn read_matrix<Component: Named, Matrix>(
        self,
    ) -> Result<MatrixStartup<Component, Matrix>, MatrixReadRefusal>
    where
        Matrix: Contracted,
        Signal<Matrix>: Restorable<Matrix>,
    {
        let keeper = MatrixKeeper::from(self.value().place.matrix_path(Component::name()));
        let matrix = keeper
            .read_at_startup()
            .map_err(|refusal| MatrixReadRefusal {
                path: keeper.path().to_owned(),
                refusal,
            })?;
        Ok(MatrixStartup {
            startup: self,
            matrix,
            keeper,
            component: PhantomData,
        })
    }
}

impl<Component: Named, Matrix> MatrixStartup<Component, Matrix> {
    /// Binds both listeners, then writes one `NexusListening` reply on the
    /// bootstrap connection. A bind failure sends no reply; an unavailable
    /// reply channel is diagnosed without stopping startup.
    ///
    /// An unset setting in the restored Matrix does not hold back binding.
    /// The Nexus answers an input that needs it with an output of its own.
    pub fn bind_listeners(self) -> io::Result<ListeningNexus<Component, Matrix>> {
        let (bootstrap, reply) = self.startup.into_parts();
        let admission = UnixAdmission::try_from(&bootstrap.admission)
            .map_err(|detail| io::Error::new(io::ErrorKind::InvalidInput, detail))?;
        let listeners = Listeners::bind(&bootstrap.place, admission)?;
        reply.nexus_listening();
        Ok(ListeningNexus {
            listeners,
            matrix: self.matrix,
            keeper: self.keeper,
        })
    }
}
