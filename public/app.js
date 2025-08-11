const state = {
  id: null,
  ws: null,
  pc: null,
  localStream: null,
  remoteStream: null,
  peerId: null,
  makingOffer: false,
  ignoreOffer: false,
  polite: false,
  // WebSocket media relay fallback state
  relayActive: false,
  recorder: null,
  mediaSource: null,
  sourceBuffer: null,
  relayQueue: [],
  relayMime: null,
  fallbackTimerId: null,
};

const elements = {
  startBtn: document.getElementById('startBtn'),
  nextBtn: document.getElementById('nextBtn'),
  stopBtn: document.getElementById('stopBtn'),
  toggleMic: document.getElementById('toggleMic'),
  toggleCam: document.getElementById('toggleCam'),
  localVideo: document.getElementById('localVideo'),
  remoteVideo: document.getElementById('remoteVideo'),
  chatLog: document.getElementById('chatLog'),
  chatMsg: document.getElementById('chatMsg'),
  sendBtn: document.getElementById('sendBtn'),
  language: document.getElementById('language'),
  topic: document.getElementById('topic'),
  stats: document.getElementById('stats'),
};

function logSys(text) {
  const div = document.createElement('div');
  div.className = 'sys';
  div.textContent = text;
  elements.chatLog.appendChild(div);
  elements.chatLog.scrollTop = elements.chatLog.scrollHeight;
}

function addBubble(text, me = false) {
  const div = document.createElement('div');
  div.className = me ? 'bubble me' : 'bubble';
  div.textContent = text;
  const wrap = document.createElement('div');
  wrap.className = me ? 'me' : 'them';
  wrap.appendChild(div);
  elements.chatLog.appendChild(wrap);
  elements.chatLog.scrollTop = elements.chatLog.scrollHeight;
}

function setSearchingUI(searching) {
  if (!elements.startBtn) return;
  if (searching) {
    elements.startBtn.disabled = true;
    elements.startBtn.classList.add('loading');
    elements.startBtn.textContent = 'Searching...';
  } else {
    elements.startBtn.disabled = false;
    elements.startBtn.classList.remove('loading');
    elements.startBtn.textContent = 'Start';
  }
}

// WebSocket media relay fallback utilities
function bufToB64(buf) {
  const bytes = new Uint8Array(buf);
  let binary = '';
  for (let i = 0; i < bytes.length; i++) binary += String.fromCharCode(bytes[i]);
  return btoa(binary);
}
function b64ToBuf(b64) {
  const bin = atob(b64);
  const len = bin.length;
  const bytes = new Uint8Array(len);
  for (let i = 0; i < len; i++) bytes[i] = bin.charCodeAt(i);
  return bytes.buffer;
}

function setupReceiverMSE(mime) {
  stopRelay(false);
  state.mediaSource = new MediaSource();
  elements.remoteVideo.srcObject = null;
  elements.remoteVideo.src = URL.createObjectURL(state.mediaSource);
  state.relayQueue = [];
  state.relayMime = mime;
  state.mediaSource.addEventListener('sourceopen', () => {
    try {
      state.sourceBuffer = state.mediaSource.addSourceBuffer(mime);
      state.sourceBuffer.mode = 'sequence';
      state.sourceBuffer.addEventListener('updateend', () => {
        if (state.relayQueue.length && !state.sourceBuffer.updating) {
          const chunk = state.relayQueue.shift();
          state.sourceBuffer.appendBuffer(chunk);
        }
      });
    } catch (e) {
      logSys('MSE not supported for mime: ' + mime);
    }
  });
}

function appendRelayChunk(buf) {
  if (!state.mediaSource || !state.sourceBuffer) return;
  if (!state.sourceBuffer.updating && state.relayQueue.length === 0) {
    state.sourceBuffer.appendBuffer(buf);
  } else {
    state.relayQueue.push(buf);
  }
  document.querySelector('.video-wrapper.remote .placeholder').style.display = 'none';
  try { elements.remoteVideo.play(); } catch {}
}

function startRelay() {
  if (state.relayActive || !state.localStream) return;
  const mimeOptions = [
    'video/webm;codecs=vp9,opus',
    'video/webm;codecs=vp8,opus',
    'video/webm'
  ];
  let mime = null;
  for (const m of mimeOptions) {
    if (MediaRecorder.isTypeSupported(m)) { mime = m; break; }
  }
  if (!mime) { logSys('MediaRecorder unsupported'); return; }
  try {
    state.recorder = new MediaRecorder(state.localStream, { mimeType: mime, videoBitsPerSecond: 1200000 });
  } catch (e) {
    logSys('Unable to start relay recorder');
    return;
  }
  state.recorder.ondataavailable = async (ev) => {
    if (!ev.data || ev.data.size === 0) return;
    try {
      const buf = await ev.data.arrayBuffer();
      send({ type: 'relayChunk', mime, data: bufToB64(buf) });
    } catch {}
  };
  state.recorder.onstart = () => { state.relayActive = true; send({ type: 'relayStart', mime }); };
  state.recorder.onstop = () => { state.relayActive = false; };
  state.recorder.start(300);
  logSys('Using WebSocket relay fallback.');
}

function stopRelay(stopSender = true) {
  try {
    if (stopSender && state.recorder && state.relayActive) state.recorder.stop();
  } catch {}
  state.relayActive = false;
  state.recorder = null;
  if (state.mediaSource) {
    try { if (elements.remoteVideo.src) URL.revokeObjectURL(elements.remoteVideo.src); } catch {}
    state.mediaSource = null;
    state.sourceBuffer = null;
    state.relayQueue = [];
    state.relayMime = null;
    elements.remoteVideo.removeAttribute('src');
    elements.remoteVideo.load();
  }
}

async function initMedia() {
  // Reuse existing stream if tracks are live, else reacquire
  const hasLiveTracks = state.localStream && state.localStream.getTracks().some(t => t.readyState === 'live');
  if (hasLiveTracks) return;
  try {
    if (state.localStream) {
      state.localStream.getTracks().forEach(t => t.stop());
    }
    state.localStream = await navigator.mediaDevices.getUserMedia({ audio: true, video: { width: { ideal: 1280 }, height: { ideal: 720 } } });
    elements.localVideo.srcObject = state.localStream;
    try { await elements.localVideo.play(); } catch {}
  } catch (e) {
    logSys('Unable to access camera/microphone.');
    throw e;
  }
}

async function getIceConfig() {
  try {
    const res = await fetch('/config');
    if (res.ok) return await res.json();
  } catch {}
  return { iceServers: [
    { urls: 'stun:stun.l.google.com:19302' },
    { urls: 'stun:global.stun.twilio.com:3478?transport=udp' }
  ]};
}

async function createPC() {
  const cfg = await getIceConfig();
  const pc = new RTCPeerConnection(cfg);

  state.remoteStream = new MediaStream();
  elements.remoteVideo.srcObject = state.remoteStream;

  // Ensure we are prepared to send/receive both media types
  try {
    pc.addTransceiver('video', { direction: 'sendrecv' });
    pc.addTransceiver('audio', { direction: 'sendrecv' });
  } catch {}

  // Add local tracks if available
  if (state.localStream) {
    state.localStream.getTracks().forEach(t => pc.addTrack(t, state.localStream));
  }

  pc.ontrack = (ev) => {
    if (ev.streams && ev.streams[0]) {
      ev.streams[0].getTracks().forEach(t => state.remoteStream.addTrack(t));
    } else if (ev.track) {
      state.remoteStream.addTrack(ev.track);
    }
    document.querySelector('.video-wrapper.remote .placeholder').style.display = 'none';
    try { elements.remoteVideo.play(); } catch {}
  };

  pc.onicecandidate = ({ candidate }) => {
    if (candidate && state.peerId) {
      send({ type: 'signal', to: state.peerId, data: { candidate } });
    }
  };

  pc.onconnectionstatechange = () => {
    if (pc.connectionState === 'connected') {
      elements.nextBtn.disabled = false;
      if (state.fallbackTimerId) { clearTimeout(state.fallbackTimerId); state.fallbackTimerId = null; }
      if (state.relayActive || state.mediaSource) stopRelay();
      try { elements.remoteVideo.srcObject = state.remoteStream; } catch {}
    }
    if (["failed", "disconnected", "closed"].includes(pc.connectionState)) {
      elements.nextBtn.disabled = true;
      if (pc.connectionState === 'failed' && !state.relayActive) {
        startRelay();
      }
    }
  };

  // Perfect Negotiation pattern
  pc.onnegotiationneeded = async () => {
    if (!state.peerId) return; // wait until matched so we know where to send
    try {
      state.makingOffer = true;
      const offer = await pc.createOffer();
      await pc.setLocalDescription(offer);
      send({ type: 'signal', to: state.peerId, data: { description: pc.localDescription } });
    } catch (err) {
      console.error(err);
    } finally {
      state.makingOffer = false;
    }
  };

  return pc;
}

function connectWS() {
  if (state.ws && state.ws.readyState === WebSocket.OPEN) return;
  const ws = new WebSocket((location.protocol === 'https:' ? 'wss://' : 'ws://') + location.host);
  state.ws = ws;

  ws.onopen = () => {
    logSys('Connected to server.');
  };

  ws.onmessage = async (ev) => {
    const msg = JSON.parse(ev.data);
    switch (msg.type) {
      case 'welcome':
        state.id = msg.id;
        break;
      case 'stats':
        if (elements.stats) elements.stats.textContent = `Online: ${msg.online} · In queue: ${msg.inQueue}`;
        break;
      case 'match':
        state.peerId = msg.peerId;
        state.polite = state.id.localeCompare(state.peerId) < 0; // tie-breaker for perfect negotiation
        logSys('Matched with a stranger. Say hi!');
        if (!state.localStream) await initMedia();
        if (!state.pc) state.pc = await createPC();
        setSearchingUI(false);
        if (state.fallbackTimerId) { clearTimeout(state.fallbackTimerId); }
        state.fallbackTimerId = setTimeout(() => {
          if (!state.pc || state.pc.connectionState !== 'connected') startRelay();
        }, 7000);
        // onnegotiationneeded will fire after adding tracks and now peerId is known
        break;
      case 'signal': {
        if (!state.pc) state.pc = await createPC();
        const pc = state.pc;
        const data = msg.data;
        try {
          if (data.description) {
            const offerCollision = data.description.type === 'offer' && (state.makingOffer || pc.signalingState !== 'stable');
            state.ignoreOffer = !state.polite && offerCollision;
            if (state.ignoreOffer) return;

            await pc.setRemoteDescription(data.description);
            if (data.description.type === 'offer') {
              const answer = await pc.createAnswer();
              await pc.setLocalDescription(answer);
              send({ type: 'signal', to: state.peerId, data: { description: pc.localDescription } });
            }
          } else if (data.candidate) {
            try {
              await pc.addIceCandidate(data.candidate);
            } catch (err) {
              if (!state.ignoreOffer) throw err; // Suppress errors if ignoring offers
            }
          }
        } catch (err) {
          console.error(err);
        }
        break;
      }
      case 'relayStart': {
        setupReceiverMSE(msg.mime);
        break;
      }
      case 'relayChunk': {
        const buf = b64ToBuf(msg.data);
        appendRelayChunk(new Uint8Array(buf));
        break;
      }
      case 'chat':
        addBubble(msg.text);
        break;
      case 'typing':
        // Optionally show typing indicator
        break;
      case 'system':
        if (msg.event === 'disconnected') {
          teardownPeer('Disconnected: ' + msg.reason);
        }
        break;
      default:
        break;
    }
  };

  ws.onclose = () => logSys('Server connection closed.');
  ws.onerror = () => logSys('Server connection error.');
}

function send(obj) {
  if (state.ws && state.ws.readyState === WebSocket.OPEN) state.ws.send(JSON.stringify(obj));
}

function teardownPeer(reason = '', { keepLocal = true } = {}) {
  if (reason) logSys(reason);
  if (state.fallbackTimerId) { clearTimeout(state.fallbackTimerId); state.fallbackTimerId = null; }
  if (state.pc) {
    try { if (!keepLocal) state.pc.getSenders().forEach(s => { try { s.track && s.track.stop(); } catch {} }); } catch {}
    try { state.pc.close(); } catch {}
  }
  if (state.remoteStream) {
    state.remoteStream.getTracks().forEach(t => t.stop());
  }
  stopRelay();
  state.pc = null;
  state.remoteStream = null;
  state.peerId = null;
  document.querySelector('.video-wrapper.remote .placeholder').style.display = 'grid';
  elements.remoteVideo.srcObject = null;
  elements.remoteVideo.removeAttribute('src');
  try { elements.remoteVideo.load(); } catch {}
  elements.nextBtn.disabled = true;

  if (!keepLocal) {
    if (state.localStream) state.localStream.getTracks().forEach(t => t.stop());
    state.localStream = null;
    elements.localVideo.srcObject = null;
  }
}

async function startMatching() {
  connectWS();
  await initMedia();
  // Delay creating the peer connection until we have a match
  send({ type: 'enqueue', prefs: { language: elements.language.value || null, topic: elements.topic.value || null } });
  setSearchingUI(true);
  elements.nextBtn.disabled = true;
}

function stopAll() {
  send({ type: 'dequeue' });
  if (state.peerId) send({ type: 'next' });
  teardownPeer('Stopped.', { keepLocal: false });
  setSearchingUI(false);
}

function next() {
  send({ type: 'next' });
  teardownPeer('Searching for a new match...', { keepLocal: true });
  startMatching();
}

// Escape handler: pressing ESC acts like Next
window.addEventListener('keydown', (e) => {
  if (e.key === 'Escape') {
    next();
  }
});

function sendChat() {
  const text = elements.chatMsg.value.trim();
  if (!text) return;
  addBubble(text, true);
  elements.chatMsg.value = '';
  send({ type: 'chat', text });
}

// UI events

elements.startBtn.addEventListener('click', startMatching);

elements.stopBtn.addEventListener('click', stopAll);

elements.nextBtn.addEventListener('click', next);

elements.toggleMic.addEventListener('click', () => {
  if (!state.localStream) return;
  const track = state.localStream.getAudioTracks()[0];
  if (track) track.enabled = !track.enabled;
});

elements.toggleCam.addEventListener('click', () => {
  if (!state.localStream) return;
  const track = state.localStream.getVideoTracks()[0];
  if (track) track.enabled = !track.enabled;
});

elements.sendBtn.addEventListener('click', sendChat);

elements.chatMsg.addEventListener('keydown', (e) => {
  if (e.key === 'Enter') sendChat();
  else send({ type: 'typing', state: true });
});

elements.chatMsg.addEventListener('blur', () => send({ type: 'typing', state: false }));
