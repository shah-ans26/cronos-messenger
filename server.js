// server.js
const WebSocket = require('ws');
const mongoose = require('mongoose');
require('dotenv').config();

const PORT = process.env.PORT || 8080;
const wss = new WebSocket.Server({ port: PORT });

// 1. Connect to MongoDB
mongoose.connect(process.env.MONGO_URI)
  .then(() => console.log('Connected to the Cronos Database!'))
  .catch(err => console.error('Database connection error:', err));

// 2. Define the User Schema
const userSchema = new mongoose.Schema({
  username: { type: String, unique: true, required: true },
  publicKey: { type: String, required: true }
});
const User = mongoose.model('User', userSchema);

// 3. Track Active Connections
const activeConnections = new Map(); 

wss.on('connection', function connection(ws) {
  let myUsername = null;

  ws.on('message', async function incoming(messageStr) {
    try {
      const data = JSON.parse(messageStr);

      switch (data.type) {
        case 'register':
          let user = await User.findOne({ username: data.username });
          if (user) {
            user.publicKey = data.publicKey;
            await user.save();
          } else {
            user = new User({ username: data.username, publicKey: data.publicKey });
            await user.save();
          }
          myUsername = data.username;
          activeConnections.set(myUsername, ws);
          ws.send(JSON.stringify({ type: 'registered', username: myUsername }));
          console.log(`[Cronos]: ${myUsername} came online.`);
          break;

        case 'lookup':
          const targetUser = await User.findOne({ username: data.targetUsername });
          if (targetUser) {
            ws.send(JSON.stringify({
              type: 'lookup_response', targetUsername: targetUser.username, publicKey: targetUser.publicKey, success: true
            }));
          } else {
            ws.send(JSON.stringify({ type: 'lookup_response', success: false, message: 'User not found in Cronos.' }));
          }
          break;

        case 'encrypted_message':
          const recipientWs = activeConnections.get(data.recipientUsername);
          if (recipientWs && recipientWs.readyState === WebSocket.OPEN) {
            recipientWs.send(JSON.stringify({
              type: 'incoming_message', senderUsername: myUsername, message: data.message, nonce: data.nonce, senderPubKey: data.senderPubKey
            }));
          } else {
            ws.send(JSON.stringify({ type: 'error', message: 'User is currently offline.' }));
          }
          break;
      }
    } catch (e) {
      console.error('Error parsing message:', e);
    }
  });

  ws.on('close', () => {
    if (myUsername) {
      activeConnections.delete(myUsername);
      console.log(`[Cronos]: ${myUsername} went offline.`);
    }
  });
});

console.log(`Cronos Node running on port ${PORT}`);