/**
 * HistoryView
 *
 * Manages the recent job runs panel.
 * Receives an array of job records from the controller and renders them.
 */
class HistoryView {

    constructor() {
        this.historyList       = document.getElementById('historyList');
        this.refreshHistoryBtn = document.getElementById('refreshHistoryBtn');
    }

    /**
     * Binds the refresh button.
     * @param {Function} handler
     */
    onRefresh(handler) {
        this.refreshHistoryBtn.addEventListener('click', handler);
    }

    /**
     * Renders a list of job history records.
     * @param {Array<{job_name, status, completed_at}>} jobs
     */
    render(jobs) {
        if (!jobs || jobs.length === 0) {
            this.historyList.innerHTML = `
                <div class="history-empty">No recent runs found</div>
            `;
            return;
        }

        this.historyList.innerHTML = jobs.map(job => `
            <div class="history-item">
                <span class="history-item__name">${this._formatJobName(job.job_name)}</span>
                <span class="history-item__time">${this._formatTime(job.completed_at)}</span>
                <span class="history-item__status history-item__status--${job.status}">
                    ${job.status.toUpperCase()}
                </span>
            </div>
        `).join('');
    }

    /**
     * Shows a loading state while history is being fetched.
     */
    showLoading() {
        this.historyList.innerHTML = `
            <div class="history-empty">FETCHING HISTORY...</div>
        `;
    }

    /**
     * Shows an error state if history fetch failed.
     */
    showError() {
        this.historyList.innerHTML = `
            <div class="history-empty" style="color: var(--error)">
                COULD NOT LOAD HISTORY
            </div>
        `;
    }

    // ─── Private helpers ──────────────────────────────────

    _formatJobName(name) {
        if (!name) return 'UNKNOWN JOB';
        return name.replace(/_/g, ' ').toUpperCase();
    }

    _formatTime(timestamp) {
        if (!timestamp) return '—';
        try {
            const date = new Date(timestamp);
            return date.toLocaleString('en-US', {
                month:  'short',
                day:    'numeric',
                hour:   '2-digit',
                minute: '2-digit'
            });
        } catch {
            return timestamp;
        }
    }
}
