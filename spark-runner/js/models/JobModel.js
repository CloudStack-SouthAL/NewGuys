/**
 * JobModel
 * 
 * Responsible for all data and API communication.
 * No DOM interaction — pure data layer.
 * Talks to the Flask backend at localhost:5000.
 */
class JobModel {

    constructor() {
        this.API_BASE = 'http://localhost:5000';

        // Job metadata catalogue — describes each available job
        this.JOB_CATALOGUE = {
        // In JobModel.js add to JOB_CATALOGUE
            simplebench: {
            label:    'SimpleBench',
            executor: 'Spark Pod',
            output:   'TimescaleDB → benchmark_results',
            duration: '~1 min'
},
            terasort: {
                label:    'Terasort',
                executor: 'YARN / local[*]',
                output:   'PostgreSQL → terasort_results',
                duration: '~15–45 min'
            },
            random_forest: {
                label:    'Random Forest',
                executor: 'YARN / local[*]',
                output:   'PostgreSQL → rf_results',
                duration: '~10–30 min'
            },
            wordcount: {
                label:    'Word Count',
                executor: 'local[*]',
                output:   'PostgreSQL → wc_results',
                duration: '~2–5 min'
            }
        };

        // Tracks the currently polling job
        this._pollInterval = null;
    }

    /**
     * Returns metadata for a given job key.
     * @param {string} jobKey
     * @returns {object|null}
     */
    getJobMeta(jobKey) {
        return this.JOB_CATALOGUE[jobKey] || null;
    }

    /**
     * Sends a POST to /run-job to start a Spark job.
     * Returns immediately with a job_id — does not wait for completion.
     * @param {string} jobKey
     * @returns {Promise<{job_id: string}>}
     */
    async startJob(jobKey) {
        const response = await fetch(`${this.API_BASE}/run-job`, {
            method:  'POST',
            headers: { 'Content-Type': 'application/json' },
            body:    JSON.stringify({ job: jobKey })
        });

        if (!response.ok) {
            const err = await response.json();
            throw new Error(err.message || 'Failed to start job');
        }

        return response.json();
    }

    /**
     * Polls GET /job-status/:jobId every intervalMs milliseconds.
     * Calls onUpdate(statusData) each poll.
     * Stops polling when status is success or failed.
     * @param {string} jobId
     * @param {Function} onUpdate  — called with status object each poll
     * @param {number} intervalMs  — polling frequency in ms
     */
    pollJobStatus(jobId, onUpdate, intervalMs = 3000) {
        this.stopPolling();

        this._pollInterval = setInterval(async () => {
            try {
                const response = await fetch(`${this.API_BASE}/job-status/${jobId}`);
                const data = await response.json();
                onUpdate(data);

                if (data.status === 'success' || data.status === 'failed') {
                    this.stopPolling();
                }
            } catch (err) {
                onUpdate({ status: 'error', message: err.message });
                this.stopPolling();
            }
        }, intervalMs);
    }

    /**
     * Stops any active polling interval.
     */
    stopPolling() {
        if (this._pollInterval) {
            clearInterval(this._pollInterval);
            this._pollInterval = null;
        }
    }

    /**
     * Fetches recent job history from GET /job-history.
     * @returns {Promise<Array>}
     */
    async fetchHistory() {
        const response = await fetch(`${this.API_BASE}/job-history`);
        if (!response.ok) throw new Error('Could not fetch history');
        const data = await response.json();
        return data.recent_jobs || [];
    }
}
