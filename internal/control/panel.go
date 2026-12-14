package control

const panelHTML = `<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1" />
  <title>sing-box 1.15 Mock API Control</title>
  <style>
    :root { color-scheme: dark light; font-family: ui-sans-serif, system-ui, -apple-system, sans-serif; }
    body { max-width: 980px; margin: 24px auto; padding: 0 16px; line-height: 1.45; }
    h1 { font-size: 1.4rem; margin-bottom: 4px; }
    .sub { opacity: 0.75; margin-bottom: 20px; font-size: 0.9rem; }
    .grid { display: grid; grid-template-columns: repeat(auto-fit, minmax(300px, 1fr)); gap: 16px; }
    .card { border: 1px solid rgba(128,128,128,0.35); border-radius: 10px; padding: 14px; }
    .card h2 { font-size: 1rem; margin: 0 0 10px; }
    .row { display: flex; flex-wrap: wrap; gap: 8px; margin-bottom: 8px; align-items: center; }
    input, select, button { padding: 6px 10px; border-radius: 6px; border: 1px solid rgba(128,128,128,0.45); font: inherit; }
    button { cursor: pointer; }
    pre { background: rgba(128,128,128,0.12); padding: 10px; border-radius: 8px; overflow-x: auto; font-size: 0.82rem; }
  </style>
</head>
<body>
  <h1>sing-box 1.15 Mock API Control Panel</h1>
  <div class="sub">Self-contained local mock control interface (<a href="/_mock/state">/_mock/state</a>)</div>

  <div class="grid">
    <div class="card">
      <h2>Scenario &amp; Simulation</h2>
      <div class="row">
        <select id="scenario">
          <option value="full">full</option>
          <option value="minimal">minimal</option>
          <option value="auth-challenges">auth-challenges</option>
          <option value="degraded">degraded</option>
          <option value="empty">empty</option>
        </select>
        <input id="seed" type="number" value="1" style="width:80px" />
        <label><input id="staticMode" type="checkbox" /> Static</label>
        <button onclick="resetState()">Reset</button>
      </div>
      <div class="row">
        <button onclick="sim('pause')">Pause</button>
        <button onclick="sim('resume')">Resume</button>
        <button onclick="sim('step', 1)">Step +1</button>
        <button onclick="sim('step', 5)">Step +5</button>
      </div>
      <div class="row">
        <button onclick="setSvc('STARTED')">STARTED</button>
        <button onclick="setSvc('STARTING')">STARTING</button>
        <button onclick="setSvc('FATAL', 'simulated fatal failure')">FATAL</button>
      </div>
    </div>

    <div class="card">
      <h2>Events &amp; VPN Challenges</h2>
      <div class="row">
        <input id="tsTag" value="ts-main" style="width:100px" />
        <button onclick="tsState('Running')">TS Running</button>
        <button onclick="tsState('NeedsLogin')">TS NeedsLogin</button>
        <button onclick="tsIncoming()">+Taildrop Incoming</button>
      </div>
      <div class="row">
        <input id="ocTag" value="oc-corp" style="width:100px" />
        <button onclick="ocChallenge('form')">OC Form</button>
        <button onclick="ocChallenge('browser')">OC Browser</button>
      </div>
      <div class="row">
        <input id="ovpnTag" value="ovpn-corp" style="width:100px" />
        <button onclick="ovpnChallenge('credentials')">OVPN Creds</button>
        <button onclick="ovpnChallenge('open-url')">OVPN URL</button>
      </div>
      <div class="row">
        <input id="ikev2Tag" value="ikev2-corp" style="width:100px" />
        <button onclick="ikev2State('connecting')">IKEv2 Connecting</button>
        <button onclick="ikev2State('connected')">IKEv2 Connected</button>
        <button onclick="ikev2State('error')">IKEv2 Error</button>
      </div>
    </div>

    <div class="card">
      <h2>Runtime Config &amp; Logs</h2>
      <div class="row">
        <button onclick="post('/_mock/config', {trafficAvailable: true})">Traffic ON</button>
        <button onclick="post('/_mock/config', {trafficAvailable: false})">Traffic OFF</button>
        <button onclick="post('/_mock/config', {connectionTrackingAvailable: true})">ConnTrack ON</button>
        <button onclick="post('/_mock/config', {connectionTrackingAvailable: false})">ConnTrack OFF</button>
      </div>
      <div class="row">
        <input id="logMsg" value="manual mock log event" style="flex:1" />
        <button onclick="appendLog()">Append Log</button>
      </div>
    </div>

    <div class="card">
      <h2>Fault Injection</h2>
      <div class="row">
        <input id="faultMethod" value="SelectOutbound" style="width:140px" />
        <input id="faultCode" value="UNAVAILABLE" style="width:130px" />
        <input id="faultCount" type="number" value="1" style="width:60px" />
      </div>
      <div class="row">
        <input id="faultDelay" type="number" value="0" placeholder="delayMs" style="width:90px" />
        <button onclick="addFault()">Set Fault</button>
        <button onclick="clearFaults()">Clear Faults</button>
      </div>
    </div>
  </div>

  <h3>Live State Summary <button onclick="refresh()">Refresh</button></h3>
  <pre id="out">Loading...</pre>

  <script>
    async function req(method, url, body) {
      const opts = { method, headers: {} };
      if (body !== undefined) {
        opts.headers['Content-Type'] = 'application/json';
        opts.body = JSON.stringify(body);
      }
      const res = await fetch(url, opts);
      const data = await res.json();
      document.getElementById('out').textContent = JSON.stringify(data, null, 2);
      return data;
    }
    const post = (url, body) => req('POST', url, body);
    const refresh = () => req('GET', '/_mock/state');
    function resetState() {
      post('/_mock/reset', {
        scenario: document.getElementById('scenario').value,
        seed: Number(document.getElementById('seed').value) || 1,
        static: document.getElementById('staticMode').checked
      });
    }
    const sim = (action, ticks) => post('/_mock/simulation', ticks ? { action, ticks } : { action });
    const setSvc = (status, errorMessage) => post('/_mock/service-status', errorMessage ? { status, errorMessage } : { status });
    const tsState = (backendState) => post('/_mock/events/tailscale/' + encodeURIComponent(document.getElementById('tsTag').value) + '/state', { backendState });
    const tsIncoming = () => post('/_mock/events/taildrop/' + encodeURIComponent(document.getElementById('tsTag').value) + '/incoming', { name: 'incoming-bundle.zip', size: 131072 });
    const ocChallenge = (kind) => post('/_mock/events/openconnect/' + encodeURIComponent(document.getElementById('ocTag').value) + '/challenge', { kind });
    const ovpnChallenge = (kind) => post('/_mock/events/openvpn/' + encodeURIComponent(document.getElementById('ovpnTag').value) + '/challenge', { kind });
    const ikev2State = (state) => post('/_mock/events/ikev2/' + encodeURIComponent(document.getElementById('ikev2Tag').value) + '/state', state === 'error' ? { state, error: 'simulated IKEv2 error', lastError: 'peer authentication failed' } : { state });
    const appendLog = () => post('/_mock/events/log', { level: 'INFO', message: document.getElementById('logMsg').value });
    const addFault = () => post('/_mock/faults', {
      method: document.getElementById('faultMethod').value,
      code: document.getElementById('faultCode').value,
      delayMs: Number(document.getElementById('faultDelay').value) || 0,
      count: Number(document.getElementById('faultCount').value) || 0
    });
    const clearFaults = () => req('DELETE', '/_mock/faults');
    refresh();
  </script>
</body>
</html>
`
