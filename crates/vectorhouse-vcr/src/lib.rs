//! Token-scrubbing HTTP VCR recorder, secret leak scanner, and `--strict-diff` conformance replayer.

pub mod cassette;
pub mod error;
pub mod recorder;
pub mod replayer;
pub mod scrubber;

pub use cassette::{VcrCassette, VcrInteraction, VcrRequest, VcrResponse};
pub use error::VcrError;
pub use recorder::{ProbeSpec, VcrRecorder};
pub use replayer::{compare_json_shape, DiffMismatch, ReplayReport, VcrReplayer};
pub use scrubber::{LeakFinding, Scrubber};
