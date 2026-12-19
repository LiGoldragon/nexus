//! The wire of a Nexus's meta socket: the Nexus's own Signal, with the
//! readiness exchange wrapped around it. Neither wrapper is CLI text.

use std::marker::PhantomData;

use signal::{ContractDigest, Contracted, Greeting, Handshake};

use crate::{Acknowledged, Listening};

/// One query on the meta socket. The output is part of the contract's
/// greeting, but contributes no bytes to a query.
#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Debug, PartialEq, Eq)]
pub enum MetaQuery<Input, Output> {
    Listening(Listening, PhantomData<fn() -> Output>),
    Input(Input),
}

impl<Input, Output> MetaQuery<Input, Output> {
    pub fn listening() -> Self {
        Self::Listening(Listening {}, PhantomData)
    }
}

/// One answer on the meta socket.
#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Debug, PartialEq, Eq)]
pub enum MetaResponse<Output> {
    Acknowledged(Acknowledged),
    Output(Output),
}

// As with Dispatch and Delivery, the generic wire heads are written by
// hand. The concrete payloads and the generated control words bear their
// own digests. The phantom output does not enter the query's digest.
impl<Input: Contracted, Output> Contracted for MetaQuery<Input, Output> {
    const CONTRACT_DIGEST: ContractDigest = Handshake::composed(
        Handshake::of_source("Library\n[]\n[ MetaQuery<Input>.[ Listening Input ] ]\n")
            .contract_digest,
        &[Listening::CONTRACT_DIGEST, Input::CONTRACT_DIGEST],
    );
}

impl<Output: Contracted> Contracted for MetaResponse<Output> {
    const CONTRACT_DIGEST: ContractDigest = Handshake::composed(
        Handshake::of_source("Library\n[]\n[ MetaResponse<Output>.[ Acknowledged Output ] ]\n")
            .contract_digest,
        &[Acknowledged::CONTRACT_DIGEST, Output::CONTRACT_DIGEST],
    );
}

impl<Input: Contracted, Output: Contracted> Greeting for MetaQuery<Input, Output> {
    const GREETING: ContractDigest = Handshake::composed(
        Self::CONTRACT_DIGEST,
        &[MetaResponse::<Output>::CONTRACT_DIGEST],
    );
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_meta_greeting_changes_with_either_inner_type() {
        type Original = MetaQuery<Listening, Acknowledged>;
        type OtherInput = MetaQuery<Acknowledged, Acknowledged>;
        type OtherOutput = MetaQuery<Listening, Listening>;

        assert_ne!(Original::GREETING, OtherInput::GREETING);
        assert_ne!(Original::GREETING, OtherOutput::GREETING);
        assert_eq!(Original::CONTRACT_DIGEST, OtherOutput::CONTRACT_DIGEST);
        assert_ne!(
            Original::GREETING,
            Handshake::composed(Listening::CONTRACT_DIGEST, &[Acknowledged::CONTRACT_DIGEST])
        );
    }
}
