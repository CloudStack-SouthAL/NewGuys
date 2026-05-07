/**
 * StatusView
 *
 * Manages everything inside the status panel.
 * Receives data from the controller — never fetches data itself.
 */
class StatusView {

    constructor() {
        this.statusState     = document.getElementById('statusState');
        this.statusIndicator = document.getElementById('statusIndicator');
        this.progressWrap    = document.getElementById('progressWrap');
        this.progressFill    = document.getElementById('progressFill');
        this.progressLabel   = document.getElementById('progressLabel');
        this.logPanel        = document.getElementById('logPanel');
        this.logBody         = document.getElementById('logBody');
        this.logClearBtn     = document.getElementById('logClearBtn');
    }

    /**
     * Binds the clear log button.
     * @param {Function} handler
     */
    onClearLog(handler) {
        this.logClearBtn.addEventListener('click', handler);
    }

    /**
     * Renders the idle state — no job running.
     */
    showIdle() {
        this._setIndicator('idle');
        this.statusState.innerHTML = `<span class="state-idle">AWAITING JOB SELECTION</span>`;
        this.progressWrap.style.display = 'none';
        this.logPanel.style.display = 'none';
    }

    /**
     * Renders the running state with animated progress.
     * @param {string} jobLabel  — human readable job name
     */
    showRunning(jobLabel) {
        this._setIndicator('running');
        this.statusState.innerHTML = `<span class="state-running">▶ RUNNING — ${jobLabel.toUpperCase()}</span>`;
        this.progressWrap.style.display = 'block';
        this.logPanel.style.display = 'block';
        this._animateProgress();
    }

    /**
     * Renders the success state.
     * @param {string} jobLabel
     * @param {number} rowCount  — rows written to postgres (optional)
     */
    showSuccess(jobLabel, rowCount = null) {
        this._setIndicator('success');
        const rows = rowCount !== null ? ` // ${rowCount} ROWS WRITTEN` : '';
        this.statusState.innerHTML = `<span class="state-success">✓ COMPLETE — ${jobLabel.toUpperCase()}${rows}</span>`;
        this._setProgress(100, 'COMPLETE');
    }

    /**
     * Renders the error state.
     * @param {string} message
     */
    showError(message) {
        this._setIndicator('error');
        this.statusState.innerHTML = `<span class="state-error">✕ FAILED — ${message}</span>`;
        this._setProgress(0, 'FAILED');
        this.progressFill.style.background = 'var(--error)';
    }

    /**
     * Appends a line to the log output.
     * @param {string} text
     * @param {'info'|'success'|'error'|'warn'} level
     */
    appendLog(text, level = 'info') {
        this.logPanel.style.display = 'block';
        const entry = document.createElement('span');
        entry.className = `log-entry log-entry--${level}`;
        entry.textContent = `[${this._timestamp()}] ${text}`;
        this.logBody.appendChild(entry);
        // Auto scroll to bottom
        this.logBody.scrollTop = this.logBody.scrollHeight;
    }

    /**
     * Clears the log output.
     */
    clearLog() {
        this.logBody.innerHTML = '';
    }

    // ─── Private helpers ──────────────────────────────────

    _setIndicator(state) {
        this.statusIndicator.className = `status-indicator ${state}`;
    }

    _setProgress(pct, label) {
        this.progressFill.style.width = `${pct}%`;
        this.progressLabel.textContent = label;
    }

    _animateProgress() {
        // Simulates indeterminate progress — reaches ~85% then holds
        // Real progress would come from the backend if it exposes it
        this.progressFill.style.background = 'var(--accent)';
        let pct = 0;
        const tick = () => {
            if (pct < 85) {
                pct += Math.random() * 3;
                this._setProgress(Math.min(pct, 85), 'PROCESSING...');
                setTimeout(tick, 400 + Math.random() * 600);
            }
        };
        this._setProgress(0, 'INITIALIZING...');
        setTimeout(tick, 600);
    }

    _timestamp() {
        const now = new Date();
        return now.toTimeString().split(' ')[0];
    }
}
