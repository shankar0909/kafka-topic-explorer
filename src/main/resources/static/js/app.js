const basePath = window.location.pathname.startsWith('/kafka-topic-browser') ? '/kafka-topic-browser' : '';

const browseTab = document.getElementById('browseTab');
const publishTab = document.getElementById('publishTab');
const browsePanel = document.getElementById('browsePanel');
const publishPanel = document.getElementById('publishPanel');

const topicInput = document.getElementById('topic');
const modeSelect = document.getElementById('mode');
const maxMessagesInput = document.getElementById('maxMessages');
const fetchButton = document.getElementById('fetchButton');
const startButton = document.getElementById('startButton');
const stopButton = document.getElementById('stopButton');
const clearButton = document.getElementById('clearButton');
const modeHelp = document.getElementById('modeHelp');

const publishTopicInput = document.getElementById('publishTopic');
const publishKeyInput = document.getElementById('publishKey');
const publishPayloadInput = document.getElementById('publishPayload');
const validatePayloadButton = document.getElementById('validatePayloadButton');
const publishButton = document.getElementById('publishButton');

const statusBox = document.getElementById('status');
const resultsBox = document.getElementById('results');
const countBadge = document.getElementById('countBadge');
const messagesPanel = document.getElementById('messagesPanel');

let livePollTimer = null;

browseTab.addEventListener('click', () => switchTab('browse'));
publishTab.addEventListener('click', () => switchTab('publish'));
modeSelect.addEventListener('change', updateModeButtons);
fetchButton.addEventListener('click', fetchExistingMessages);
startButton.addEventListener('click', startLiveCapture);
stopButton.addEventListener('click', stopLiveCapture);
clearButton.addEventListener('click', clearResults);
validatePayloadButton.addEventListener('click', validatePublishJson);
publishButton.addEventListener('click', publishMessage);

updateModeButtons();

function switchTab(tab) {
    const publish = tab === 'publish';
    publishTab.classList.toggle('active', publish);
    browseTab.classList.toggle('active', !publish);
    publishPanel.classList.toggle('hidden', !publish);
    browsePanel.classList.toggle('hidden', publish);
    messagesPanel.classList.toggle('hidden', publish);
    setStatus('Ready.');
}

function updateModeButtons() {
    const liveMode = modeSelect.value === 'LIVE_CAPTURE';
    fetchButton.classList.toggle('hidden', liveMode);
    startButton.classList.toggle('hidden', !liveMode);
    stopButton.classList.toggle('hidden', !liveMode);
    modeHelp.textContent = liveMode
        ? 'Captures only messages published after Start Capture is clicked.'
        : 'Fetches existing records from the topic up to the configured limit.';
}

function browsePayload() {
    return {
        topic: topicInput.value.trim(),
        maxMessages: Number(maxMessagesInput.value || 100)
    };
}

function validateBrowsePayload(payload) {
    if (!payload.topic) throw new Error('Topic is required.');
    if (!payload.maxMessages || payload.maxMessages < 1) throw new Error('Max Messages must be greater than zero.');
}

async function fetchExistingMessages() {
    try {
        setBusy(true, 'Fetching existing messages...');
        const payload = browsePayload();
        validateBrowsePayload(payload);
        const response = await postJson('/api/browser/fetch', payload);
        renderMessages(response.messages || []);
        setStatus(`Fetched ${response.count || 0} message(s).`);
    } catch (error) {
        setStatus(error.message, true);
    } finally {
        setBusy(false);
    }
}

async function startLiveCapture() {
    try {
        setBusy(true, 'Starting live capture...');
        clearResults(false);
        const payload = browsePayload();
        validateBrowsePayload(payload);
        await postJson('/api/browser/live/start', payload);
        setStatus('Live capture started. Produce a Kafka event now.');
        startPollingLiveMessages();
    } catch (error) {
        setStatus(error.message, true);
    } finally {
        setBusy(false);
    }
}

async function stopLiveCapture() {
    try {
        setBusy(true, 'Stopping live capture...');
        stopPollingLiveMessages();
        const response = await postJson('/api/browser/live/stop', {});
        renderMessages(response.messages || []);
        setStatus('Live capture stopped.');
    } catch (error) {
        setStatus(error.message, true);
    } finally {
        setBusy(false);
    }
}

function startPollingLiveMessages() {
    stopPollingLiveMessages();
    livePollTimer = setInterval(loadLiveMessages, 1000);
    loadLiveMessages();
}

function stopPollingLiveMessages() {
    if (livePollTimer) {
        clearInterval(livePollTimer);
        livePollTimer = null;
    }
}

async function loadLiveMessages() {
    try {
        const response = await fetch(apiUrl('/api/browser/live/messages'));
        const body = await parseResponse(response);
        renderMessages(body.messages || []);
        if (!body.running) {
            stopPollingLiveMessages();
            setStatus(`Live capture stopped. Captured ${body.count || 0} message(s).`);
        } else {
            setStatus(`Live capture running. Captured ${body.count || 0} message(s).`);
        }
    } catch (error) {
        stopPollingLiveMessages();
        setStatus(error.message, true);
    }
}

function validatePublishJson() {
    try {
        JSON.parse(publishPayloadInput.value);
        setStatus('Payload is valid JSON.');
    } catch (error) {
        setStatus(`Invalid JSON: ${error.message}`, true);
    }
}

async function publishMessage() {
    try {
        setBusy(true, 'Publishing message...');
        const payload = {
            topic: publishTopicInput.value.trim(),
            key: publishKeyInput.value.trim() || null,
            payload: publishPayloadInput.value
        };
        if (!payload.topic) throw new Error('Topic is required.');
        if (!payload.payload || !payload.payload.trim()) throw new Error('Payload is required.');
        JSON.parse(payload.payload);

        const response = await postJson('/api/publisher/send', payload);
        setStatus(`Published successfully. Partition ${response.partition}, Offset ${response.offset}.`);
    } catch (error) {
        setStatus(error.message, true);
    } finally {
        setBusy(false);
    }
}

async function postJson(path, payload) {
    const response = await fetch(apiUrl(path), {
        method: 'POST',
        headers: {'Content-Type': 'application/json'},
        body: JSON.stringify(payload)
    });
    return parseResponse(response);
}

function apiUrl(path) {
    return `${basePath}${path}`;
}

async function parseResponse(response) {
    const body = await response.json().catch(() => ({}));
    if (!response.ok) {
        throw new Error(body.message || `Request failed with HTTP ${response.status}`);
    }
    return body;
}

function renderMessages(messages) {
    countBadge.textContent = `${messages.length} message${messages.length === 1 ? '' : 's'}`;
    if (!messages.length) {
        resultsBox.className = 'results empty';
        resultsBox.textContent = 'No messages loaded.';
        return;
    }

    resultsBox.className = 'results';
    resultsBox.innerHTML = '';
    messages.forEach((message, index) => {
        const article = document.createElement('article');
        article.className = 'message';
        article.innerHTML = `
            <div class="message-meta">
                <strong>#${index + 1}</strong>
                <span>Partition: ${escapeHtml(String(message.partition))}</span>
                <span>Offset: ${escapeHtml(String(message.offset))}</span>
                <span>Key: ${escapeHtml(message.key ?? '')}</span>
            </div>
            <pre>${escapeHtml(formatValue(message.value))}</pre>
        `;
        resultsBox.appendChild(article);
    });
}

function formatValue(value) {
    if (value === null || value === undefined) return '';
    try {
        return JSON.stringify(JSON.parse(value), null, 2);
    } catch {
        return String(value);
    }
}

function clearResults(showReady = true) {
    renderMessages([]);
    if (showReady) setStatus('Ready.');
}

function setBusy(busy, message) {
    fetchButton.disabled = busy;
    startButton.disabled = busy;
    stopButton.disabled = busy;
    publishButton.disabled = busy;
    validatePayloadButton.disabled = busy;
    if (message) setStatus(message);
}

function setStatus(message, isError = false) {
    statusBox.textContent = message;
    statusBox.style.color = isError ? '#b42318' : '#64748b';
}

function escapeHtml(value) {
    return String(value)
        .replaceAll('&', '&amp;')
        .replaceAll('<', '&lt;')
        .replaceAll('>', '&gt;')
        .replaceAll('"', '&quot;')
        .replaceAll("'", '&#039;');
}
