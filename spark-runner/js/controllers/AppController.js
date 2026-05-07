/**
 * AppController
 *
 * The single orchestrator. Instantiates the model and all views,
 * wires their events together, and coordinates the data flow.
 *
 * Data flow:
 *   User interaction → Controller → Model (fetch/mutate) → View (render)
 *
 * Views never talk to the model directly.
 * The model never touches the DOM.
 */
class AppController {

    constructor() {
        this.model         = new JobModel();
        this.selectorView  = new JobSelectorView();
        this.statusView    = new StatusView();
        this.historyView   = new HistoryView();
    }

    /**
     * Bootstraps the application.
     * Called once on DOMContentLoaded.
     */
    init() {
        this._bindEvents();
        this.statusView.showIdle();
        this._loadHistory();
    }

    // ─── Event binding ────────────────────────────────────

    _bindEvents() {
        // Job selector changed
        this.selectorView.onJobChange((jobKey) => {
            this._handleJobSelected(jobKey);
        });

        // Run button clicked
        this.selectorView.onRunClick(() => {
            this._handleRunJob();
        });

        // Clear log button
        this.statusView.onClearLog(() => {
            this.statusView.clearLog();
        });

        // Refresh history button
        this.historyView.onRefresh(() => {
            this._loadHistory();
        });
    }

    // ─── Handlers ─────────────────────────────────────────

    /**
     * Called when a job is selected from the dropdown.
     * Fetches job metadata and updates the selector view.
     * @param {string} jobKey
     */
    _handleJobSelected(jobKey) {
        if (!jobKey) {
            this.selectorView.renderMeta(null);
            this.selectorView.setDisabled();
            return;
        }

        const meta = this.model.getJobMeta(jobKey);
        this.selectorView.renderMeta(meta);
        this.selectorView.setReady();
    }

    /**
     * Called when the run button is clicked.
     * Starts the job via the model, updates views, begins polling.
     */
    async _handleRunJob() {
        const jobKey = this.selectorView.getSelectedJob();
        if (!jobKey) return;

        const meta = this.model.getJobMeta(jobKey);
        const jobLabel = meta ? meta.label : jobKey;

        // Update UI to running state
        this.selectorView.setRunning();
        this.statusView.showRunning(jobLabel);
        this.statusView.clearLog();
        this.statusView.appendLog(`Submitting job: ${jobLabel}`, 'info');

        try {
            // Tell the model to start the job
            const { job_id } = await this.model.startJob(jobKey);
            this.statusView.appendLog(`Job accepted — ID: ${job_id}`, 'info');
            this.statusView.appendLog(`Polling for status every 3 seconds...`, 'info');

            // Poll for status updates
            this.model.pollJobStatus(job_id, (statusData) => {
                this._handleStatusUpdate(statusData, jobLabel);
            });

        } catch (err) {
            this.statusView.appendLog(`Failed to submit: ${err.message}`, 'error');
            this.statusView.showError(err.message);
            this.selectorView.setReady();
        }
    }

    /**
     * Called each time a poll returns a status update.
     * @param {object} statusData  — {status, message, output, rows_written}
     * @param {string} jobLabel
     */
    _handleStatusUpdate(statusData, jobLabel) {
        const { status, message, output } = statusData;

        if (status === 'running') {
            if (message) {
                this.statusView.appendLog(message, 'info');
            }
            return;
        }

        if (status === 'success') {
            this.statusView.appendLog('Job completed successfully', 'success');
            if (output) this.statusView.appendLog(output, 'info');
            this.statusView.showSuccess(jobLabel, statusData.rows_written);
            this.selectorView.setReady();
            this._loadHistory(); // Refresh history after success
            return;
        }

        if (status === 'failed' || status === 'error') {
            const errMsg = message || 'Unknown error';
            this.statusView.appendLog(`Error: ${errMsg}`, 'error');
            if (output) this.statusView.appendLog(output, 'error');
            this.statusView.showError(errMsg);
            this.selectorView.setReady();
            return;
        }
    }

    // ─── History ──────────────────────────────────────────

    /**
     * Loads and renders recent job history.
     */
    async _loadHistory() {
        this.historyView.showLoading();
        try {
            const jobs = await this.model.fetchHistory();
            this.historyView.render(jobs);
        } catch {
            this.historyView.showError();
        }
    }
}
