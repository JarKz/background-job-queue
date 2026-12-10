use std::time::Duration;

use async_channel::Receiver;
use repository::job_list::JobId;

use crate::ApplicationState;

pub struct Worker {
    pub application_state: ApplicationState,
    pub queue: Receiver<JobId>,
    pub interval: Duration,
}

impl Worker {
    pub async fn run(&mut self) {
        loop {
            tokio::time::sleep(self.interval).await;
        }
    }
}
