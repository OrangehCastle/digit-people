const http = require('http');
const fs = require('fs');
const path = require('path');
const WebSocket = require('ws');

const PORT = process.env.PORT || 3000;

// ===== HTTP SERVER — serves the HTML file =====
const server = http.createServer((req, res) => {
  if (req.url === '/' || req.url === '/index.html') {
    fs.readFile(path.join(__dirname, 'index.html'), (err, data) => {
      if (err) {
        res.writeHead(500);
        res.end('Error loading page');
        return;
      }
      res.writeHead(200, { 'Content-Type': 'text/html' });
      res.end(data);
    });
  } else {
    res.writeHead(404);
    res.end('Not found');
  }
});

// ===== WEBSOCKET SERVER — handles LAN multiplayer =====
const wss = new WebSocket.Server({ server });

// Track all hosted lobbies: { lobbyId: { host: ws, hostName: string, projectName: string, projectData: object, guests: [ws, ...] } }
const lobbies = {};

// Track which lobby each client is in
const clientLobby = new Map();

function broadcast(lobbyId, message, excludeWs) {
  const lobby = lobbies[lobbyId];
  if (!lobby) return;
  const msg = JSON.stringify(message);
  const allClients = [lobby.host, ...lobby.guests];
  allClients.forEach(ws => {
    if (ws !== excludeWs && ws.readyState === WebSocket.OPEN) {
      ws.send(msg);
    }
  });
}

function sendLobbies(ws) {
  const list = Object.entries(lobbies).map(([id, lobby]) => ({
    id,
    hostName: lobby.hostName,
    projectName: lobby.projectName,
    guests: lobby.guests.length,
  }));
  ws.send(JSON.stringify({ type: 'lobby_list', lobbies: list }));
}

wss.on('connection', (ws) => {
  console.log('Client connected');

  // Send lobby list on connect
  sendLobbies(ws);

  ws.on('message', (raw) => {
    let msg;
    try { msg = JSON.parse(raw); } catch { return; }

    switch (msg.type) {

      // ===== HOST a lobby =====
      case 'host_lobby': {
        const id = msg.hostName.toLowerCase().replace(/\s+/g, '_') + '_' + Date.now();
        lobbies[id] = {
          host: ws,
          hostName: msg.hostName,
          projectName: msg.projectName,
          projectData: msg.projectData || null,
          guests: [],
        };
        clientLobby.set(ws, id);
        ws.send(JSON.stringify({ type: 'hosted', lobbyId: id }));
        console.log(`Lobby hosted: ${msg.projectName} by ${msg.hostName}`);
        // Broadcast updated lobby list to everyone
        wss.clients.forEach(c => { if (c.readyState === WebSocket.OPEN) sendLobbies(c); });
        break;
      }

      // ===== JOIN a lobby =====
      case 'join_lobby': {
        const lobby = lobbies[msg.lobbyId];
        if (!lobby) {
          ws.send(JSON.stringify({ type: 'error', message: 'Lobby not found' }));
          break;
        }
        lobby.guests.push(ws);
        clientLobby.set(ws, msg.lobbyId);
        // Send project data to the joiner
        ws.send(JSON.stringify({
          type: 'joined',
          lobbyId: msg.lobbyId,
          projectData: lobby.projectData,
          hostName: lobby.hostName,
          projectName: lobby.projectName,
        }));
        // Notify host
        lobby.host.send(JSON.stringify({
          type: 'guest_joined',
          guestName: msg.guestName || 'Guest',
        }));
        console.log(`Guest joined lobby: ${msg.lobbyId}`);
        wss.clients.forEach(c => { if (c.readyState === WebSocket.OPEN) sendLobbies(c); });
        break;
      }

      // ===== SYNC project state (from host or guest edit) =====
      case 'sync_state': {
        const lobbyId = clientLobby.get(ws);
        if (!lobbyId || !lobbies[lobbyId]) break;
        lobbies[lobbyId].projectData = msg.projectData;
        broadcast(lobbyId, { type: 'sync_state', projectData: msg.projectData }, ws);
        break;
      }

      // ===== LEAVE lobby =====
      case 'leave_lobby': {
        const lobbyId = clientLobby.get(ws);
        if (lobbyId && lobbies[lobbyId]) {
          const lobby = lobbies[lobbyId];
          if (lobby.host === ws) {
            // Host left — close lobby
            broadcast(lobbyId, { type: 'lobby_closed' });
            delete lobbies[lobbyId];
            console.log(`Lobby closed: ${lobbyId}`);
          } else {
            lobby.guests = lobby.guests.filter(g => g !== ws);
            lobby.host.send(JSON.stringify({ type: 'guest_left' }));
          }
          clientLobby.delete(ws);
          wss.clients.forEach(c => { if (c.readyState === WebSocket.OPEN) sendLobbies(c); });
        }
        break;
      }

      // ===== REQUEST lobby list =====
      case 'get_lobbies': {
        sendLobbies(ws);
        break;
      }
    }
  });

  ws.on('close', () => {
    // Clean up on disconnect
    const lobbyId = clientLobby.get(ws);
    if (lobbyId && lobbies[lobbyId]) {
      const lobby = lobbies[lobbyId];
      if (lobby.host === ws) {
        broadcast(lobbyId, { type: 'lobby_closed' });
        delete lobbies[lobbyId];
        console.log(`Lobby closed (host disconnected): ${lobbyId}`);
      } else {
        lobby.guests = lobby.guests.filter(g => g !== ws);
        if (lobby.host.readyState === WebSocket.OPEN) {
          lobby.host.send(JSON.stringify({ type: 'guest_left' }));
        }
      }
      clientLobby.delete(ws);
      wss.clients.forEach(c => { if (c.readyState === WebSocket.OPEN) sendLobbies(c); });
    }
    console.log('Client disconnected');
  });
});

// ===== GET LOCAL IP for display =====
function getLocalIP() {
  const interfaces = require('os').networkInterfaces();
  for (const name of Object.keys(interfaces)) {
    for (const iface of interfaces[name]) {
      if (iface.family === 'IPv4' && !iface.internal) {
        return iface.address;
      }
    }
  }
  return 'localhost';
}

server.listen(PORT, '0.0.0.0', () => {
  const ip = getLocalIP();
  console.log('');
  console.log('  ╔══════════════════════════════════════════╗');
  console.log('  ║        🧠  Digital People Server         ║');
  console.log('  ╠══════════════════════════════════════════╣');
  console.log(`  ║  Port:    ${PORT}                            ║`);
  console.log(`  ║  Local:   http://localhost:${PORT}          ║`);
  console.log(`  ║  Network: http://${ip}:${PORT}     ║`);
  console.log('  ║                                          ║');
  console.log('  ║  Share the Network URL with others       ║');
  console.log('  ║  on your LAN to collaborate!             ║');
  console.log('  ╚══════════════════════════════════════════╝');
  console.log('');
});
