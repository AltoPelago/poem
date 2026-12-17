const binding = document.querySelector('#binding');
const counter = document.querySelector('#counter');
const queue = document.querySelector('#queue');
const toggle = document.querySelector('#queue-toggle');
const reconnect = document.querySelector('#reconnect');
const processed = document.querySelector('#processed');
const emptyQueue = document.querySelector('#empty-queue');
const refreshError = document.querySelector('#refresh-error');
const status = document.querySelector('#status');
const outcome = document.querySelector('#outcome');
const buttons = document.querySelectorAll('button');
let state;

function showState() {
    refreshError.textContent = '';
    const selected = state.queues[binding.value];
    reconnect.hidden = binding.value !== 'websocket';
    counter.textContent = state.counter;
    queue.textContent = (selected.paused ? 'Paused' : 'Running') + ' · capacity ' + state.capacity;
    toggle.textContent = selected.paused ? 'Resume queue' : 'Pause queue';
    processed.replaceChildren(...selected.recent.map(message => {
        const item = document.createElement('li');
        item.textContent = message;
        return item;
    }));
    emptyQueue.hidden = selected.recent.length > 0;
}

async function request(path, options) {
    const response = await fetch(path, options);
    const data = await response.json();
    if (!response.ok) throw new Error(data.error);
    return data;
}

async function run(action, value) {
    const transport = binding.options[binding.selectedIndex].text;
    for (const button of buttons) button.disabled = true;
    status.textContent = transport + ' · ' + action + ' in progress';
    try {
        const result = await request('/action', {
            method: 'POST',
            headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify({ binding: binding.value, action, value }),
        });
        state = result.state;
        showState();
        status.textContent = transport + ' · ' + action;
        const messages = { pause: 'Queue paused.', resume: 'Queue resumed.', reconnect: 'WebSocket connections reopened.' };
        outcome.textContent = result.outcome ? JSON.stringify(result.outcome, null, 2) : messages[action];
    } catch (error) {
        status.textContent = transport + ' · ' + action + ' failed';
        outcome.textContent = error.message;
    } finally {
        for (const button of buttons) button.disabled = false;
    }
}

for (const button of buttons) button.disabled = true;
try {
    state = await request('/state');
    showState();
    status.textContent = 'Ready';
    for (const form of document.querySelectorAll('form')) {
        form.addEventListener('submit', event => {
            event.preventDefault();
            void run(form.dataset.action, new FormData(form).get('value'));
        });
    }
    toggle.addEventListener('click', () => {
        void run(state.queues[binding.value].paused ? 'resume' : 'pause');
    });
    reconnect.addEventListener('click', () => { void run('reconnect'); });
    binding.addEventListener('change', showState);
    document.querySelector('#refresh').addEventListener('click', async () => {
        for (const button of buttons) button.disabled = true;
        try {
            state = await request('/state');
            showState();
        } catch (error) {
            refreshError.textContent = 'Could not refresh observations. ' + error.message;
        } finally {
            for (const button of buttons) button.disabled = false;
        }
    });
    for (const button of buttons) button.disabled = false;
} catch (error) {
    status.textContent = 'Could not load the playground';
    outcome.textContent = error.message;
}
