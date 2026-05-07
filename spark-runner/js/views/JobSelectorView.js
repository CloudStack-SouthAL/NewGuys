/**
 * JobSelectorView
 *
 * Manages the job selector dropdown, metadata display,
 * and run button state.
 */
class JobSelectorView {

    constructor() {
        this.jobSelect  = document.getElementById('jobSelect');
        this.runBtn     = document.getElementById('runBtn');
        this.jobMeta    = document.getElementById('jobMeta');
        this.metaExecutor = document.getElementById('metaExecutor');
        this.metaOutput   = document.getElementById('metaOutput');
        this.metaDuration = document.getElementById('metaDuration');
    }

    /**
     * Returns the currently selected job key.
     * @returns {string}
     */
    getSelectedJob() {
        return this.jobSelect.value;
    }

    /**
     * Binds the job selection change event.
     * @param {Function} handler — called with the selected job key
     */
    onJobChange(handler) {
        this.jobSelect.addEventListener('change', () => {
            handler(this.jobSelect.value);
        });
    }

    /**
     * Binds the run button click event.
     * @param {Function} handler
     */
    onRunClick(handler) {
        this.runBtn.addEventListener('click', () => {
            if (!this.runBtn.disabled) handler();
        });
    }

    /**
     * Renders job metadata beneath the selector.
     * @param {{executor, output, duration}|null} meta
     */
    renderMeta(meta) {
        if (!meta) {
            this.metaExecutor.textContent = '—';
            this.metaOutput.textContent   = '—';
            this.metaDuration.textContent = '—';
            this.jobMeta.classList.remove('active');
            return;
        }

        this.metaExecutor.textContent = meta.executor;
        this.metaOutput.textContent   = meta.output;
        this.metaDuration.textContent = meta.duration;
        this.jobMeta.classList.add('active');
    }

    /**
     * Sets the run button to its normal ready state.
     */
    setReady() {
        this.runBtn.disabled = false;
        this.runBtn.classList.remove('running');
        this.runBtn.querySelector('.run-btn__text').textContent = 'EXECUTE JOB';
        this.runBtn.querySelector('.run-btn__icon').textContent = '▶';
        this.jobSelect.disabled = false;
    }

    /**
     * Sets the run button to its disabled/no-selection state.
     */
    setDisabled() {
        this.runBtn.disabled = true;
        this.runBtn.classList.remove('running');
        this.jobSelect.disabled = false;
    }

    /**
     * Sets the run button to its running state — disables input.
     */
    setRunning() {
        this.runBtn.disabled = true;
        this.runBtn.classList.add('running');
        this.runBtn.querySelector('.run-btn__text').textContent = 'RUNNING...';
        this.runBtn.querySelector('.run-btn__icon').textContent = '◼';
        this.jobSelect.disabled = true;
    }
}
