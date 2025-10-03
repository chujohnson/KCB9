const WebSocket = require('ws');
const http = require('http');
const fs = require('fs');
const path = require('path');

// Server Configuration - Optimized for Render
const PORT = process.env.PORT || 3000;
const MAX_PLAYERS = 4;
const PING_INTERVAL = 15000; // 15 seconds - more aggressive for Render
const CLIENT_TIMEOUT = 45000; // 45 seconds - aggressive timeout detection
const RECONNECT_TIMEOUT = 90000; // 90 seconds - longer grace period
const HEARTBEAT_INTERVAL = 10000; // 10 seconds - client heartbeat

// Game state and player tracking
let gameState = {
    players: [],
    gameStarted: false,
    hostId: null,
    phase: 'waiting',
    round: 1,
    currentPlayer: 0,
    biddingStartPlayer: 0,
    roundStartPlayer: 0,
    trump: null,
    dynamicTrump: null,
    currentTrick: [],
    leadSuit: null,
    playerHands: {},
    scores: {},
    bids: {},
    tricksWon: {},
    trickHistory: [],
    trickWinnerIndex: null,
    trickCountdown: 0,
    chatMessages: [],
    dealing: false,
    completingTrick: false,
    completingRound: false
};

const clients = new Map();
const disconnectedPlayers = new Map();
const clientLastSeen = new Map(); // Track last activity

// Game Rules Engine
const GAME_RULES = {
    MAX_ROUNDS: 13,
    
    calculateScore: function(bid, tricksWon) {
        if (bid === tricksWon) {
            return 10 + (bid * bid);
        } else {
            const difference = Math.abs(bid - tricksWon);
            return -(difference * difference);
        }
    },
    
    getForbiddenBid: function(currentBids, round) {
        const totalCurrentBids = currentBids.reduce((sum, bid) => sum + (bid || 0), 0);
        const remainingPlayers = 4 - currentBids.filter(bid => bid !== null && bid !== undefined).length;
        
        if (remainingPlayers === 1) {
            const forbiddenValue = round - totalCurrentBids;
            return (forbiddenValue >= 0 && forbiddenValue <= round) ? forbiddenValue : -1;
        }
        return -1;
    },
    
    isCardPlayable: function(card, playerHand, leadSuit) {
        if (!leadSuit) return true;
        if (card.suit === leadSuit) return true;
        
        const hasLeadSuit = playerHand.some(c => c.suit === leadSuit);
        return !hasLeadSuit;
    }
};

// Card System
const CARD_SYSTEM = {
    suits: ['\u2660', '\u2665', '\u2666', '\u2663'],
    values: ['2', '3', '4', '5', '6', '7', '8', '9', '10', 'J', 'Q', 'K', 'A'],
    
    createDeck: function() {
        const deck = [];
        this.suits.forEach(suit => {
            this.values.forEach(value => {
                deck.push({ 
                    suit, 
                    value, 
                    numValue: this.getCardValue(value) 
                });
            });
        });
        return this.shuffleDeck(deck);
    },
    
    shuffleDeck: function(deck) {
        for (let i = deck.length - 1; i > 0; i--) {
            const j = Math.floor(Math.random() * (i + 1));
            [deck[i], deck[j]] = [deck[j], deck[i]];
        }
        return deck;
    },
    
    getCardValue: function(value) {
        switch (value) {
            case 'A': return 14;
            case 'K': return 13;
            case 'Q': return 12;
            case 'J': return 11;
            default: return parseInt(value);
        }
    }
};

// Trick System
const TRICK_SYSTEM = {
    determineTrickWinner: function(trick, leadSuit, trump) {
        let winner = trick[0];
        let winningCard = trick[0].card;
        
        for (let i = 1; i < trick.length; i++) {
            const currentCard = trick[i].card;
            
            if (currentCard.suit === trump && winningCard.suit !== trump) {
                winner = trick[i];
                winningCard = currentCard;
            }
            else if (currentCard.suit === trump && winningCard.suit === trump) {
                if (currentCard.numValue > winningCard.numValue) {
                    winner = trick[i];
                    winningCard = currentCard;
                }
            }
            else if (currentCard.suit === leadSuit && winningCard.suit === leadSuit) {
                if (currentCard.numValue > winningCard.numValue) {
                    winner = trick[i];
                    winningCard = currentCard;
                }
            }
            else if (currentCard.suit === leadSuit && winningCard.suit !== leadSuit && winningCard.suit !== trump) {
                winner = trick[i];
                winningCard = currentCard;
            }
        }
        
        return winner;
    }
};

// Create HTTP server with health check endpoint for Render
const server = http.createServer((req, res) => {
    // Health check endpoint for Render
    if (req.url === '/health' || req.url === '/healthz') {
        res.writeHead(200, { 'Content-Type': 'application/json' });
        res.end(JSON.stringify({ 
            status: 'ok',
            players: gameState.players.length,
            gameStarted: gameState.gameStarted,
            uptime: process.uptime()
        }));
        return;
    }
    
    // Serve client
    if (req.url === '/' || req.url === '/index.html') {
        fs.readFile(path.join(__dirname, 'client.html'), (err, data) => {
            if (err) {
                res.writeHead(404);
                res.end('Client file not found');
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

// Create WebSocket server with enhanced configuration
const wss = new WebSocket.Server({ 
    server,
    clientTracking: true,
    perMessageDeflate: false, // Disable compression for better performance
    maxPayload: 100 * 1024 // 100KB max message size
});

console.log('Starting King Chu Bridge Server (Render-optimized)...');

// WebSocket connection handling with enhanced stability
wss.on('connection', (ws, req) => {
    console.log('New client connected from:', req.socket.remoteAddress);
    
    // Setup connection metadata
    ws.isAlive = true;
    ws.lastActivity = Date.now();
    ws.missedPings = 0;
    
    // Enhanced pong handler
    ws.on('pong', () => {
        ws.isAlive = true;
        ws.missedPings = 0;
        ws.lastActivity = Date.now();
        
        if (ws.playerId) {
            clientLastSeen.set(ws.playerId, Date.now());
        }
    });
    
    ws.on('message', (message) => {
        try {
            ws.lastActivity = Date.now();
            
            if (ws.playerId) {
                clientLastSeen.set(ws.playerId, Date.now());
            }
            
            const data = JSON.parse(message);
            
            // Handle heartbeat messages
            if (data.type === 'heartbeat') {
                ws.send(JSON.stringify({ type: 'heartbeat_ack', timestamp: Date.now() }));
                return;
            }
            
            handleMessage(ws, data);
        } catch (error) {
            console.error('Invalid message:', error);
            ws.send(JSON.stringify({
                type: 'error',
                message: 'Invalid message format'
            }));
        }
    });
    
    ws.on('close', (code, reason) => {
        console.log(`Client disconnected: ${code} - ${reason}`);
        handleDisconnect(ws, false);
    });
    
    ws.on('error', (error) => {
        console.error('WebSocket error:', error.message);
        handleDisconnect(ws, false);
    });
});

// Enhanced keep-alive with multiple strategies
const pingInterval = setInterval(() => {
    const now = Date.now();
    
    wss.clients.forEach((ws) => {
        // Check if connection is stale
        const timeSinceActivity = now - ws.lastActivity;
        
        if (timeSinceActivity > CLIENT_TIMEOUT) {
            console.log('Client timed out - terminating');
            ws.terminate();
            return;
        }
        
        if (ws.isAlive === false) {
            ws.missedPings++;
            console.log(`Client missed ping (${ws.missedPings})`);
            
            // Terminate after 3 missed pings
            if (ws.missedPings >= 3) {
                console.log('Too many missed pings - terminating');
                ws.terminate();
                return;
            }
        }
        
        ws.isAlive = false;
        
        try {
            ws.ping();
        } catch (error) {
            console.error('Error sending ping:', error.message);
        }
    });
}, PING_INTERVAL);

// Additional stale connection checker
const staleCheckInterval = setInterval(() => {
    const now = Date.now();
    
    clientLastSeen.forEach((lastSeen, playerId) => {
        if (now - lastSeen > CLIENT_TIMEOUT * 2) {
            console.log(`Player ${playerId} connection appears stale`);
            const ws = clients.get(playerId);
            if (ws && ws.readyState === WebSocket.OPEN) {
                try {
                    ws.send(JSON.stringify({ type: 'ping_check' }));
                } catch (error) {
                    console.error('Error sending ping check:', error.message);
                }
            }
        }
    });
}, 30000); // Check every 30 seconds

wss.on('close', () => {
    clearInterval(pingInterval);
    clearInterval(staleCheckInterval);
});

function handleMessage(ws, data) {
    console.log(`Received: ${data.type}`);
    
    switch (data.type) {
        case 'join':
            handlePlayerJoin(ws, data);
            break;
            
        case 'reconnect':
            handlePlayerReconnect(ws, data);
            break;
            
        case 'start_game':
            handleStartGame(ws);
            break;
            
        case 'chat':
            handleChat(ws, data);
            break;
            
        case 'bid':
            handleBid(ws, data);
            break;
            
        case 'play_card':
            handlePlayCard(ws, data);
            break;
            
        case 'emoji':
            handleEmoji(ws, data);
            break;
            
        default:
            ws.send(JSON.stringify({
                type: 'error',
                message: `Unknown message type: ${data.type}`
            }));
    }
}

function handlePlayerJoin(ws, data) {
    const playerName = data.playerName?.trim();
    
    if (!playerName) {
        ws.send(JSON.stringify({ type: 'error', message: 'Player name is required' }));
        return;
    }
    
    if (gameState.players.length >= MAX_PLAYERS) {
        ws.send(JSON.stringify({ type: 'error', message: 'Game is full (4 players maximum)' }));
        return;
    }
    
    if (gameState.gameStarted) {
        ws.send(JSON.stringify({ type: 'error', message: 'Game already in progress' }));
        return;
    }
    
    if (gameState.players.some(p => p.name === playerName)) {
        ws.send(JSON.stringify({ type: 'error', message: 'Player name already taken' }));
        return;
    }
    
    const playerId = generatePlayerId();
    const player = {
        id: playerId,
        name: playerName,
        index: gameState.players.length,
        isHost: gameState.players.length === 0,
        connected: true
    };
    
    if (gameState.players.length === 0) {
        gameState.hostId = playerId;
        console.log(`${playerName} is now the host`);
    }
    
    gameState.players.push(player);
    clients.set(playerId, ws);
    clientLastSeen.set(playerId, Date.now());
    ws.playerId = playerId;
    
    console.log(`${playerName} joined as player ${player.index + 1}`);
    
    ws.send(JSON.stringify({
        type: 'join_success',
        playerId: playerId,
        playerIndex: player.index,
        isHost: player.isHost,
        serverTime: Date.now()
    }));
    
    broadcastGameState();
    broadcastChat('system', `${playerName} joined the game! (${gameState.players.length}/${MAX_PLAYERS})`);
}

function handlePlayerReconnect(ws, data) {
    const playerId = data.playerId;
    
    if (!playerId) {
        ws.send(JSON.stringify({ type: 'error', message: 'Invalid reconnection attempt' }));
        return;
    }
    
    const player = gameState.players.find(p => p.id === playerId);
    if (!player) {
        ws.send(JSON.stringify({ type: 'error', message: 'Player not found - please join as new player' }));
        return;
    }
    
    // Clear disconnect timeout
    if (disconnectedPlayers.has(playerId)) {
        clearTimeout(disconnectedPlayers.get(playerId));
        disconnectedPlayers.delete(playerId);
    }
    
    // Close old connection if it exists
    const oldWs = clients.get(playerId);
    if (oldWs && oldWs !== ws && oldWs.readyState === WebSocket.OPEN) {
        try {
            oldWs.close(1000, 'Reconnected from another session');
        } catch (error) {
            console.error('Error closing old connection:', error.message);
        }
    }
    
    // Reconnect player
    player.connected = true;
    clients.set(playerId, ws);
    clientLastSeen.set(playerId, Date.now());
    ws.playerId = playerId;
    
    console.log(`${player.name} reconnected`);
    
    ws.send(JSON.stringify({
        type: 'reconnect_success',
        playerId: playerId,
        playerIndex: player.index,
        isHost: player.isHost,
        serverTime: Date.now()
    }));
    
    broadcastGameState();
    broadcastChat('system', `${player.name} reconnected`);
}

function handleDisconnect(ws, permanent = false) {
    if (!ws.playerId) return;
    
    const player = gameState.players.find(p => p.id === ws.playerId);
    if (!player) return;
    
    console.log(`${player.name} disconnected ${permanent ? '(permanent)' : '(temporary)'}`);
    
    player.connected = false;
    clients.delete(ws.playerId);
    
    if (permanent || !gameState.gameStarted) {
        // Remove player
        clientLastSeen.delete(ws.playerId);
        gameState.players = gameState.players.filter(p => p.id !== ws.playerId);
        
        if (player.isHost && gameState.players.length > 0) {
            gameState.players[0].isHost = true;
            gameState.hostId = gameState.players[0].id;
        }
        
        gameState.players.forEach((p, index) => { p.index = index; });
        
        broadcastChat('system', `${player.name} left the game. (${gameState.players.length}/${MAX_PLAYERS})`);
        broadcastGameState();
    } else {
        // Allow reconnection
        broadcastChat('system', `${player.name} disconnected. Waiting for reconnection...`);
        
        const timeout = setTimeout(() => {
            console.log(`${player.name} reconnection timeout - ending game`);
            disconnectedPlayers.delete(ws.playerId);
            clientLastSeen.delete(ws.playerId);
            gameState.phase = 'ended';
            broadcastChat('system', `Game ended - ${player.name} did not reconnect`);
            setTimeout(() => resetGame(), 5000);
        }, RECONNECT_TIMEOUT);
        
        disconnectedPlayers.set(ws.playerId, timeout);
        broadcastGameState();
    }
}

function handleStartGame(ws) {
    const player = gameState.players.find(p => p.id === ws.playerId);
    
    if (!player || !player.isHost) {
        ws.send(JSON.stringify({ type: 'error', message: 'Only the host can start the game' }));
        return;
    }
    
    if (gameState.players.length < MAX_PLAYERS) {
        ws.send(JSON.stringify({ type: 'error', message: `Need ${MAX_PLAYERS} players to start` }));
        return;
    }
    
    initializeGame();
}

function initializeGame() {
    gameState.gameStarted = true;
    gameState.round = 1;
    
    const selectedPlayerIndex = Math.floor(Math.random() * 4);
    gameState.roundStartPlayer = selectedPlayerIndex;
    gameState.biddingStartPlayer = gameState.roundStartPlayer;
    gameState.currentPlayer = gameState.roundStartPlayer;
    
    gameState.players.forEach(player => {
        gameState.scores[player.id] = 0;
        gameState.bids[player.id] = null;
        gameState.tricksWon[player.id] = 0;
        gameState.playerHands[player.id] = [];
    });
    
    console.log('Game initialized - dealing first round');
    dealCards();
    
    broadcastChat('system', 'Game started! Good luck everyone!');
}

function dealCards() {
    if (gameState.dealing) return;
    gameState.dealing = true;
    
    console.log(`Dealing round ${gameState.round}`);
    
    gameState.currentTrick = [];
    gameState.leadSuit = null;
    gameState.dynamicTrump = null;
    gameState.trickWinnerIndex = null;
    gameState.trickCountdown = 0;
    gameState.phase = 'dealing';
    
    gameState.players.forEach(player => {
        gameState.bids[player.id] = null;
        gameState.tricksWon[player.id] = 0;
    });
    
    const deck = CARD_SYSTEM.createDeck();
    const cardsPerPlayer = gameState.round;
    
    gameState.players.forEach(player => {
        gameState.playerHands[player.id] = [];
    });
    
    for (let i = 0; i < cardsPerPlayer; i++) {
        gameState.players.forEach(player => {
            if (deck.length > 0) {
                gameState.playerHands[player.id].push(deck.pop());
            }
        });
    }
    
    if (gameState.round === 13) {
        gameState.trump = null;
        broadcastChat('system', 'Round 13: Dynamic trump!');
    } else if (deck.length > 0) {
        gameState.trump = deck[0].suit;
        broadcastChat('system', `Trump suit: ${gameState.trump}`);
    } else {
        gameState.trump = CARD_SYSTEM.suits[Math.floor(Math.random() * 4)];
        broadcastChat('system', `Trump suit: ${gameState.trump}`);
    }
    
    gameState.phase = 'bidding';
    gameState.currentPlayer = gameState.roundStartPlayer;
    gameState.dealing = false;
    
    broadcastGameState();
}

function handleBid(ws, data) {
    const player = gameState.players.find(p => p.id === ws.playerId);
    
    if (!player || gameState.currentPlayer !== player.index) {
        ws.send(JSON.stringify({ type: 'error', message: 'Not your turn to bid!' }));
        return;
    }
    
    if (gameState.phase !== 'bidding') {
        ws.send(JSON.stringify({ type: 'error', message: 'Bidding phase is over!' }));
        return;
    }
    
    const bid = data.amount;
    if (bid < 0 || bid > gameState.round) {
        ws.send(JSON.stringify({ type: 'error', message: 'Invalid bid amount' }));
        return;
    }
    
    const currentBids = gameState.players.map(p => gameState.bids[p.id]);
    const forbiddenBid = GAME_RULES.getForbiddenBid(currentBids, gameState.round);
    if (bid === forbiddenBid && forbiddenBid !== -1) {
        ws.send(JSON.stringify({ type: 'error', message: `Cannot bid ${bid}!` }));
        return;
    }
    
    gameState.bids[player.id] = bid;
    broadcastChat('system', `${player.name} bids ${bid}`);
    
    const totalBids = Object.values(gameState.bids).filter(b => b !== null).length;
    
    if (totalBids >= 4) {
        gameState.phase = 'playing';
        gameState.currentPlayer = gameState.roundStartPlayer;
        broadcastChat('system', 'All bids complete!');
    } else {
        let nextPlayerIndex = (gameState.currentPlayer + 1) % 4;
        while (gameState.bids[gameState.players[nextPlayerIndex].id] !== null) {
            nextPlayerIndex = (nextPlayerIndex + 1) % 4;
        }
        gameState.currentPlayer = nextPlayerIndex;
    }
    
    broadcastGameState();
}

function handlePlayCard(ws, data) {
    const player = gameState.players.find(p => p.id === ws.playerId);
    
    if (!player || gameState.currentPlayer !== player.index) {
        ws.send(JSON.stringify({ type: 'error', message: 'Not your turn!' }));
        return;
    }
    
    const card = data.card;
    const playerHand = gameState.playerHands[player.id];
    
    if (!GAME_RULES.isCardPlayable(card, playerHand, gameState.leadSuit)) {
        ws.send(JSON.stringify({ type: 'error', message: 'Cannot play this card!' }));
        return;
    }
    
    gameState.playerHands[player.id] = playerHand.filter(c => 
        !(c.suit === card.suit && c.value === card.value)
    );
    
    gameState.currentTrick.push({
        card: card,
        playerId: player.id,
        playerName: player.name,
        playerIndex: player.index
    });
    
    if (gameState.currentTrick.length === 1) {
        gameState.leadSuit = card.suit;
        if (gameState.round === 13) {
            gameState.dynamicTrump = card.suit;
        }
    }
    
    broadcastChat('player', `${player.name} plays ${card.value}${card.suit}`);
    
    if (gameState.currentTrick.length === 4) {
        setTimeout(() => completeTrick(), 100);
    } else {
        gameState.currentPlayer = (gameState.currentPlayer + 1) % 4;
    }
    
    broadcastGameState();
}

function completeTrick() {
    if (gameState.completingTrick) return;
    gameState.completingTrick = true;
    
    const trump = gameState.dynamicTrump || gameState.trump;
    const winner = TRICK_SYSTEM.determineTrickWinner(gameState.currentTrick, gameState.leadSuit, trump);
    
    gameState.tricksWon[winner.playerId]++;
    gameState.trickWinnerIndex = winner.playerIndex;
    gameState.phase = 'trick_winner_display';
    gameState.trickCountdown = 3;
    
    broadcastChat('system', `${winner.playerName} wins the trick!`);
    broadcastGameState();
    
    startTrickCountdown(winner);
}

function startTrickCountdown(winner) {
    const countdownTimer = setInterval(() => {
        gameState.trickCountdown--;
        
        if (gameState.trickCountdown <= 0) {
            clearInterval(countdownTimer);
            clearTrick(winner);
        }
        
        broadcastGameState();
    }, 1000);
}

function clearTrick(winner) {
    gameState.currentTrick = [];
    gameState.leadSuit = null;
    gameState.dynamicTrump = null;
    gameState.trickWinnerIndex = null;
    gameState.trickCountdown = 0;
    gameState.completingTrick = false;
    gameState.phase = 'playing';
    gameState.currentPlayer = winner.playerIndex;
    
    const allHandsEmpty = gameState.players.every(player => 
        gameState.playerHands[player.id].length === 0
    );
    
    if (allHandsEmpty) {
        completeRound();
    } else {
        broadcastGameState();
    }
}

function completeRound() {
    if (gameState.completingRound) return;
    gameState.completingRound = true;
    
    gameState.phase = 'round_complete';
    
    gameState.players.forEach(player => {
        const bid = gameState.bids[player.id] || 0;
        const tricks = gameState.tricksWon[player.id] || 0;
        const roundScore = GAME_RULES.calculateScore(bid, tricks);
        gameState.scores[player.id] = (gameState.scores[player.id] || 0) + roundScore;
    });
    
    broadcastChat('system', `Round ${gameState.round} complete!`);
    broadcastGameState();
    
    if (gameState.round >= 13) {
        setTimeout(() => completeGame(), 2000);
    } else {
        setTimeout(() => {
            gameState.round++;
            gameState.roundStartPlayer = (gameState.roundStartPlayer + 1) % 4;
            gameState.biddingStartPlayer = gameState.roundStartPlayer;
            gameState.completingRound = false;
            dealCards();
        }, 3000);
    }
}

function completeGame() {
    gameState.phase = 'game_complete';
    
    const maxScore = Math.max(...Object.values(gameState.scores));
    const winners = gameState.players.filter(player => gameState.scores[player.id] === maxScore);
    
    if (winners.length === 1) {
        broadcastChat('system', `${winners[0].name} wins with ${maxScore} points!`);
    } else {
        const winnerNames = winners.map(w => w.name).join(' and ');
        broadcastChat('system', `Tie between ${winnerNames} with ${maxScore} points!`);
    }
    
    broadcastGameState();
}

function handleChat(ws, data) {
    const player = gameState.players.find(p => p.id === ws.playerId);
    if (!player) return;
    
    const message = data.message?.trim();
    if (!message) return;
    
    broadcastChat('player', `${player.name}: ${message}`);
}

function handleEmoji(ws, data) {
    const player = gameState.players.find(p => p.id === ws.playerId);
    if (!player) return;
    
    broadcastChat('player', `${player.name}: ${data.emoji}`);
}

function broadcastGameState() {
    const message = JSON.stringify({
        type: 'game_state',
        gameState: {
            players: gameState.players,
            gameStarted: gameState.gameStarted,
            phase: gameState.phase,
            round: gameState.round,
            currentPlayer: gameState.currentPlayer,
            roundStartPlayer: gameState.roundStartPlayer,
            trump: gameState.trump,
            dynamicTrump: gameState.dynamicTrump,
            currentTrick: gameState.currentTrick,
            leadSuit: gameState.leadSuit,
            scores: gameState.scores,
            bids: gameState.bids,
            tricksWon: gameState.tricksWon,
            trickWinnerIndex: gameState.trickWinnerIndex,
            trickCountdown: gameState.trickCountdown,
            playerCount: gameState.players.length
        },
        serverTime: Date.now()
    });
    
    clients.forEach((ws, playerId) => {
        if (ws.readyState === WebSocket.OPEN) {
            try {
                const personalizedMessage = JSON.parse(message);
                personalizedMessage.myHand = gameState.playerHands[playerId] || [];
                ws.send(JSON.stringify(personalizedMessage));
            } catch (error) {
                console.error(`Error sending to player ${playerId}:`, error.message);
            }
        }
    });
}

function broadcastChat(type, message) {
    const broadcastMessage = JSON.stringify({
        type: 'chat',
        messageType: type,
        message: message,
        timestamp: Date.now()
    });
    
    console.log(`${type}: ${message}`);
    
    clients.forEach((ws) => {
        if (ws.readyState === WebSocket.OPEN) {
            try {
                ws.send(broadcastMessage);
            } catch (error) {
                console.error('Error broadcasting chat:', error.message);
            }
        }
    });
}

function resetGame() {
    console.log('Resetting game...');
    
    disconnectedPlayers.forEach(timeout => clearTimeout(timeout));
    disconnectedPlayers.clear();
    clientLastSeen.clear();
    
    gameState = {
        players: [],
        gameStarted: false,
        hostId: null,
        phase: 'waiting',
        round: 1,
        currentPlayer: 0,
        biddingStartPlayer: 0,
        roundStartPlayer: 0,
        trump: null,
        dynamicTrump: null,
        currentTrick: [],
        leadSuit: null,
        playerHands: {},
        scores: {},
        bids: {},
        tricksWon: {},
        trickHistory: [],
        trickWinnerIndex: null,
        trickCountdown: 0,
        chatMessages: [],
        dealing: false,
        completingTrick: false,
        completingRound: false
    };
    
    clients.clear();
}

function generatePlayerId() {
    return 'player_' + Date.now() + '_' + Math.random().toString(36).substr(2, 9);
}

// Graceful shutdown handler
function gracefulShutdown() {
    console.log('\nShutting down server gracefully...');
    
    clearInterval(pingInterval);
    clearInterval(staleCheckInterval);
    
    // Notify all clients
    const shutdownMessage = JSON.stringify({
        type: 'server_shutdown',
        message: 'Server is restarting. Please reconnect in a moment.'
    });
    
    wss.clients.forEach((ws) => {
        if (ws.readyState === WebSocket.OPEN) {
            try {
                ws.send(shutdownMessage);
                ws.close(1001, 'Server restart');
            } catch (error) {
                console.error('Error notifying client:', error.message);
            }
        }
    });
    
    // Close server
    server.close(() => {
        console.log('Server closed');
        process.exit(0);
    });
    
    // Force exit after 10 seconds
    setTimeout(() => {
        console.error('Forced shutdown after timeout');
        process.exit(1);
    }, 10000);
}

server.listen(PORT, '0.0.0.0', () => {
    console.log(`\n===========================================`);
    console.log(`King Chu Bridge Server (Render-Optimized)`);
    console.log(`===========================================`);
    console.log(`Port: ${PORT}`);
    console.log(`Ping Interval: ${PING_INTERVAL}ms`);
    console.log(`Client Timeout: ${CLIENT_TIMEOUT}ms`);
    console.log(`Reconnect Grace: ${RECONNECT_TIMEOUT}ms`);
    console.log(`Health Check: /health`);
    console.log(`===========================================\n`);
});

// Handle process signals for graceful shutdown
process.on('SIGTERM', gracefulShutdown);
process.on('SIGINT', gracefulShutdown);

// Handle uncaught errors
process.on('uncaughtException', (error) => {
    console.error('Uncaught Exception:', error);
});

process.on('unhandledRejection', (reason, promise) => {
    console.error('Unhandled Rejection at:', promise, 'reason:', reason);
});