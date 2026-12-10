use std::collections::HashMap;
use std::sync::atomic::AtomicBool;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use concord_common::sync::lock;
use concord_common::{CoreEvent, EventSink};
use concord_platform::HomeDir;
use concord_tls::TrustStore;
use tokio::sync::{Notify, Semaphore};
use tokio::time::Instant;

use crate::deps::{DEFAULT_TEST_TIMEOUT, GroupDeps, NodeFactory, RouteMoved, TestDefaults};
use crate::fetch::Fetcher;
use crate::selection::SelectionStore;

const LOOP_REPORT_INTERVAL: Duration = Duration::from_secs(3);
/// Aggregate cap on background health-check probes across every check. Each round already
/// caps itself at 10, but a profile with a several-thousand-node front group plus a home
/// group otherwise runs every check's round at once, and the probes compete for the same
/// carrier path they are measuring. Manual delay tests bypass this.
pub(crate) const CONFIGURED_PROBE_CONCURRENCY: usize = 20;

pub(crate) struct Shared {
    pub events: Arc<dyn EventSink>,
    pub route: Arc<dyn RouteMoved>,
    pub defaults: Arc<dyn TestDefaults>,
    pub default_url: concord_common::TestUrl,
    pub selections: Arc<SelectionStore>,
    pub home: Arc<HomeDir>,
    pub fetcher: Arc<dyn Fetcher>,
    pub factory: Arc<dyn NodeFactory>,
    pub trust: Arc<TrustStore>,
    pub tasks: concord_common::Tasks,
    pub refresh: Notify,
    pub probe_permits: Arc<Semaphore>,
    loop_reports: Mutex<HashMap<Arc<str>, Instant>>,
    pub missing_reported: AtomicBool,
}

impl Shared {
    pub fn new(deps: &GroupDeps) -> Arc<Shared> {
        Arc::new(Shared {
            events: deps.events.clone(),
            route: deps.route.clone(),
            defaults: deps.options.clone(),
            default_url: deps.default_url.clone(),
            selections: deps.selections.clone(),
            home: deps.home.clone(),
            fetcher: deps.fetcher.clone(),
            factory: deps.factory.clone(),
            trust: deps.trust.clone(),
            tasks: deps.tasks.clone(),
            refresh: Notify::new(),
            probe_permits: Arc::new(Semaphore::new(CONFIGURED_PROBE_CONCURRENCY)),
            loop_reports: Mutex::new(HashMap::new()),
            missing_reported: AtomicBool::new(false),
        })
    }

    pub fn default_timeout(&self) -> Duration {
        self.defaults
            .delay_timeout()
            .filter(|timeout| !timeout.is_zero())
            .unwrap_or(DEFAULT_TEST_TIMEOUT)
    }

    pub fn emit(&self, event: impl FnOnce() -> CoreEvent) {
        if self.events.enabled() {
            self.events.publish(event());
        }
    }

    /// Every dial through a looping dialer fails; one report stands for the burst.
    pub fn report_loop(&self, name: &Arc<str>) {
        let now = Instant::now();
        {
            let mut reports = lock(&self.loop_reports);
            if let Some(last) = reports.get(name)
                && now.duration_since(*last) < LOOP_REPORT_INTERVAL
            {
                return;
            }
            reports.insert(name.clone(), now);
        }
        self.emit(|| CoreEvent::DialerLoop(name.clone()));
    }

    pub fn request_refresh(&self) {
        self.refresh.notify_one();
    }
}
