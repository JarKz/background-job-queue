pub trait BackgroundJob {
    fn process(&self, request: String) -> ProcessResult;
}

pub enum ProcessResult {
    Success,
    Fail
}

// TODO: implement simple BackgroundJobs
