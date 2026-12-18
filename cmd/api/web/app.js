const $ = (id) => document.getElementById(id);

const state = {
  token: "",
  jobs: [],
  selectedJobId: null,
  currentPage: "overview"
};

const API = {
  jobs: "/v1/public/jobs",
  dead: "/v1/jobs/dead/page",
  stats: "/v1/public/overview",
  metrics: "/metrics"
};

function escapeHTML(value) {
  return String(value ?? "").replace(/[&<>"']/g, (char) => ({
    "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;"
  })[char]);
}

function showToast(message) {
  const toast = $("toast");
  toast.textContent = message;
  toast.classList.add("show");
  clearTimeout(showToast.timer);
  showToast.timer = setTimeout(() => toast.classList.remove("show"), 3000);
}

function formatDate(value) {
  if (!value) return "-";
  const date = new Date(value);
  return Number.isNaN(date.getTime()) ? String(value) : date.toLocaleString();
}

function getStatus(job) {
  return String(job.status || job.state || "unknown").toLowerCase();
}

function statusBadge(status) {
  const safe = escapeHTML(status);
  return `<span class="status-pill status-${safe}">${safe}</span>`;
}

async function api(path, options = {}) {
  const headers = new Headers(options.headers || {});
  if (state.token) headers.set("Authorization", `Bearer ${state.token}`);

  if (options.body && !headers.has("Content-Type")) {
    headers.set("Content-Type", "application/json");
  }

  const response = await fetch(path, { ...options, headers });
  const contentType = response.headers.get("content-type") || "";
  const body = contentType.includes("application/json")
    ? await response.json()
    : await response.text();

  if (!response.ok) {
    const message = typeof body === "string" ? body : (body.error || body.message || JSON.stringify(body));
    throw new Error(`${response.status}: ${message}`);
  }
  return body;
}

function setPage(page) {
  state.currentPage = page;

  document.querySelectorAll(".page").forEach((section) => section.classList.add("hidden"));
  $(`page-${page}`).classList.remove("hidden");

  document.querySelectorAll(".nav-item").forEach((button) => {
    button.classList.toggle("active", button.dataset.page === page);
  });

  const titles = {
    overview: "Overview",
    jobs: "Jobs",
    dead: "Dead Letter Queue",
    metrics: "Metrics"
  };
  $("page-title").textContent = titles[page] || "Overview";

  if (page === "jobs") loadJobs();
  if (page === "dead") loadDeadJobs();
  if (page === "metrics") loadMetrics();
}

function normalizeJobs(data) {
  if (Array.isArray(data)) return data;
  if (Array.isArray(data.jobs)) return data.jobs;
  if (Array.isArray(data.items)) return data.items;
  if (Array.isArray(data.results)) return data.results;
  return [];
}

function renderJobRows(jobs, target, columns = "standard") {
  if (!jobs.length) {
    const colspan = columns === "recent" ? 5 : columns === "dead" ? 5 : 6;
    $(target).innerHTML = `<tr><td colspan="${colspan}" class="empty-cell">No jobs found.</td></tr>`;
    return;
  }

  $(target).innerHTML = jobs.map((job) => {
    const id = job.id || job.job_id || "";
    const type = job.type || job.job_type || "-";
    const status = getStatus(job);
    const created = formatDate(job.created_at || job.createdAt);
    const attempt = job.attempt ?? job.attempts ?? job.attempt_count ?? "-";

    if (columns === "recent") {
      return `<tr>
        <td>${escapeHTML(String(id).slice(0, 14))}</td>
        <td>${escapeHTML(type)}</td>
        <td>${statusBadge(status)}</td>
        <td>${escapeHTML(created)}</td>
        <td>${escapeHTML(attempt)}</td>
      </tr>`;
    }

    if (columns === "dead") {
      return `<tr>
        <td>${escapeHTML(id)}</td>
        <td>${escapeHTML(type)}</td>
        <td>${statusBadge(status)}</td>
        <td>${escapeHTML(attempt)}</td>
        <td><button class="text-button" data-job-detail="${escapeHTML(id)}">Inspect</button></td>
      </tr>`;
    }

    return `<tr>
      <td>${escapeHTML(String(id).slice(0, 16))}</td>
      <td>${escapeHTML(type)}</td>
      <td>${statusBadge(status)}</td>
      <td>${escapeHTML(created)}</td>
      <td>${escapeHTML(attempt)}</td>
      <td><span class="muted">Read only</span></td>
    </tr>`;
  }).join("");
}

async function loadJobs() {
  try {
    const data = await api(`${API.jobs}?limit=100`);
    state.jobs = normalizeJobs(data);
    renderJobRows(state.jobs, "jobs-table");
    renderJobRows(state.jobs.slice(0, 6), "recent-jobs", "recent");
    $("jobs-count").textContent = `${state.jobs.length} jobs`;
    applyJobFilters();
  } catch (error) {
    $("jobs-table").innerHTML = `<tr><td colspan="6" class="empty-cell">${escapeHTML(error.message)}</td></tr>`;
    $("recent-jobs").innerHTML = `<tr><td colspan="5" class="empty-cell">Could not load recent jobs.</td></tr>`;
  }
}

function applyJobFilters() {
  const search = $("job-search").value.trim().toLowerCase();
  const status = $("job-status-filter").value;

  const filtered = state.jobs.filter((job) => {
    const id = String(job.id || job.job_id || "").toLowerCase();
    const type = String(job.type || job.job_type || "").toLowerCase();
    const matchesSearch = !search || id.includes(search) || type.includes(search);
    const matchesStatus = !status || getStatus(job) === status;
    return matchesSearch && matchesStatus;
  });

  renderJobRows(filtered, "jobs-table");
  $("jobs-count").textContent = `${filtered.length} of ${state.jobs.length} jobs`;
}

async function loadStats() {
  try {
    const data = await api(API.stats);
    const stats = data.stats || data;

    $("stat-total").textContent = stats.total ?? stats.total_jobs ?? "-";
    $("stat-queued").textContent = stats.queued ?? stats.queued_jobs ?? "-";
    $("stat-running").textContent = stats.running ?? stats.running_jobs ?? "-";
    $("stat-completed").textContent = stats.completed ?? stats.completed_jobs ?? "-";
    $("stat-cancelled").textContent = stats.cancelled ?? stats.cancelled_jobs ?? "-";
    $("stat-dead").textContent = stats.dead ?? stats.dead_letter ?? stats.dead_jobs ?? "-";
  } catch {
    ["stat-total", "stat-queued", "stat-running", "stat-completed", "stat-cancelled", "stat-dead"]
      .forEach((id) => $(id).textContent = "-");
  }
}

async function loadDeadJobs() {
  try {
    const data = await api(API.dead);
    const jobs = normalizeJobs(data);
    renderJobRows(jobs, "dead-table", "dead");
  } catch (error) {
    $("dead-table").innerHTML = `<tr><td colspan="5" class="empty-cell">${escapeHTML(error.message)}</td></tr>`;
  }
}

async function loadMetrics() {
  try {
    const metrics = await api(API.metrics);
    $("metrics-output").textContent = typeof metrics === "string"
      ? metrics
      : JSON.stringify(metrics, null, 2);
  } catch (error) {
    $("metrics-output").textContent = error.message;
  }
}

async function openJobDetails(id) {
  state.selectedJobId = id;
  $("detail-modal").classList.remove("hidden");
  $("job-detail-output").textContent = "Loading job details...";
  $("cancel-job-button").disabled = true;

  try {
    const data = await api(`${API.jobs}/${encodeURIComponent(id)}`);
    $("job-detail-output").textContent = JSON.stringify(data, null, 2);
    const job = data.job || data;
    const status = getStatus(job);
    $("cancel-job-button").disabled = ["completed", "failed", "dead", "cancelled"].includes(status);
  } catch (error) {
    $("job-detail-output").textContent = error.message;
  }
}

async function submitJob(event) {
  event.preventDefault();
  $("submit-error").textContent = "";

  let payload;
  try {
    payload = JSON.parse($("job-payload").value);
  } catch {
    $("submit-error").textContent = "Payload must be valid JSON.";
    return;
  }

  const body = {
    type: $("job-type").value,
    payload
  };

  const key = $("idempotency-key").value.trim();
  const headers = {};
  if (key) headers["Idempotency-Key"] = key;

  const button = $("submit-form").querySelector('[type="submit"]');
  button.disabled = true;
  button.textContent = "Submitting...";

  try {
    const result = await api(API.jobs, {
      method: "POST",
      headers,
      body: JSON.stringify(body)
    });
    $("submit-modal").classList.add("hidden");
    $("submit-form").reset();
    showToast("Job submitted successfully.");
    await refreshAll();
    setPage("jobs");
    $("job-detail-output").textContent = JSON.stringify(result, null, 2);
  } catch (error) {
    $("submit-error").textContent = error.message;
  } finally {
    button.disabled = false;
    button.textContent = "Submit job";
  }
}

async function cancelSelectedJob() {
  if (!state.selectedJobId) return;
  try {
    await api(`${API.jobs}/${encodeURIComponent(state.selectedJobId)}`, { method: "DELETE" });
    showToast("Cancellation request sent.");
    $("detail-modal").classList.add("hidden");
    await refreshAll();
  } catch (error) {
    showToast(`Could not cancel job: ${error.message}`);
  }
}

async function refreshAll() {
  await Promise.all([loadStats(), loadJobs()]);
}

function connect(token) {
  state.token = token.trim();
  if (!state.token) {
    $("login-error").textContent = "Enter your API token.";
    return;
  }

  $("login-error").textContent = "";
  $("connect-button").disabled = true;
  $("connect-button").textContent = "Connecting...";

  api("/healthz")
    .then(() => {
      $("login-screen").classList.add("hidden");
      $("app").classList.remove("hidden");
      $("connection-label").textContent = "API reachable";
      refreshAll();
      showToast("Connected to NEXUS API.");
    })
    .catch((error) => {
      $("login-error").textContent = `Connection failed: ${error.message}`;
      state.token = "";
    })
    .finally(() => {
      $("connect-button").disabled = false;
      $("connect-button").textContent = "Connect to NEXUS";
    });
}

document.querySelectorAll(".nav-item").forEach((button) => {
  button.addEventListener("click", () => setPage(button.dataset.page));
});

document.querySelectorAll("[data-go]").forEach((button) => {
  button.addEventListener("click", () => setPage(button.dataset.go));
});

document.querySelectorAll("[data-open-submit]").forEach((button) => {
  button.addEventListener("click", () => $("submit-modal").classList.remove("hidden"));
});

document.querySelectorAll("[data-close-submit]").forEach((button) => {
  button.addEventListener("click", () => $("submit-modal").classList.add("hidden"));
});

document.querySelectorAll("[data-close-detail]").forEach((button) => {
  button.addEventListener("click", () => $("detail-modal").classList.add("hidden"));
});

document.addEventListener("click", (event) => {
  const detailButton = event.target.closest("[data-job-detail]");
  if (detailButton) openJobDetails(detailButton.dataset.jobDetail);
});

$("connect-button").addEventListener("click", () => connect($("api-token").value));
$("api-token").addEventListener("keydown", (event) => {
  if (event.key === "Enter") connect($("api-token").value);
});

$("disconnect-button").addEventListener("click", () => {
  state.token = "";
  state.jobs = [];
  $("api-token").value = "";
  $("app").classList.add("hidden");
  $("login-screen").classList.remove("hidden");
  $("connection-label").textContent = "Disconnected";
});

$("refresh-button").addEventListener("click", refreshAll);
$("jobs-refresh").addEventListener("click", loadJobs);
$("dead-refresh").addEventListener("click", loadDeadJobs);
$("metrics-refresh").addEventListener("click", loadMetrics);
$("job-search").addEventListener("input", applyJobFilters);
$("job-status-filter").addEventListener("change", applyJobFilters);
$("submit-form").addEventListener("submit", submitJob);
$("cancel-job-button").addEventListener("click", cancelSelectedJob);


// Public demo initialization: no visitor token required.
function initializePublicDemo() {
  $("login-screen").classList.add("hidden");
  $("app").classList.remove("hidden");

  document.querySelectorAll(
    '.nav-item[data-page="dead"], .nav-item[data-page="metrics"]'
  ).forEach((element) => element.style.display = "none");

  document.querySelectorAll("[data-open-submit]").forEach((element) => {
    element.style.display = "none";
  });

  $("disconnect-button").style.display = "none";
  $("connection-label").textContent = "Public read-only demo";

  setPage("overview");
  refreshAll();
}

initializePublicDemo();
