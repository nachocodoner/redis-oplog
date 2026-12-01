const fs = require('node:fs');
const path = require('node:path');
const net = require('node:net');
const { randomInt } = require('node:crypto');
const { spawn } = require('node:child_process');
const { setTimeout: delay } = require('node:timers/promises');

async function availablePorts(count = 4) {
    for (let attempt = 0; attempt < 20; attempt++) {
        const base = randomInt(20000, 50000);
        const sockets = [];
        try {
            for (let offset = 0; offset < count; offset++) {
                const server = net.createServer();
                sockets.push(server);
                await new Promise((resolve, reject) => {
                    server.once('error', reject).listen(base + offset, '127.0.0.1', resolve);
                });
            }
            return { reader: base, writer: base + 2, redis: base + count - 1 };
        } catch (error) {
            if (error.code !== 'EADDRINUSE') throw error;
        } finally {
            for (const socket of sockets) if (socket.listening) socket.close();
        }
    }
    throw new Error('Could not find consecutive free loopback ports');
}

function createServices(app, temp) {
    const children = [];
    function start(label, executable, args, env) {
        const log = fs.openSync(path.join(temp, label + '.log'), 'w');
        try {
            const child = spawn(executable, args, {
                cwd: app, env, stdio: ['ignore', log, log], detached: true,
            });
            child.on('error', error => { child.startError = error; });
            children.push({ child, label });
        } finally {
            fs.closeSync(log);
        }
    }

    async function until(label, ready) {
        const deadline = Date.now() + 180000;
        while (Date.now() < deadline) {
            for (const { child, label: service } of children) {
                if (child.startError) throw child.startError;
                if (child.exitCode !== null || child.signalCode) throw new Error(service + ' exited');
            }
            if (ready()) return;
            await delay(100);
        }
        throw new Error('Timed out starting ' + label);
    }

    function signalGroups(signal) {
        for (const { child } of children.slice().reverse()) {
            if (!child.pid) continue;
            try { process.kill(-child.pid, signal); }
            catch (error) { if (error.code !== 'ESRCH') throw error; }
        }
    }
    async function stop() {
        signalGroups('SIGTERM');
        await delay(500);
        signalGroups('SIGKILL');
    }
    return { start, until, stop };
}

function copyLocalPackage(root, localPackage) {
    fs.mkdirSync(localPackage, { recursive: true });
    for (const name of ['package.js', 'README.md', 'redis-oplog.js', 'redis-oplog.client.js', 'lib', '.npm/package/npm-shrinkwrap.json']) {
        fs.cpSync(path.join(root, name), path.join(localPackage, name), { recursive: true });
    }
}

module.exports = { availablePorts, createServices, copyLocalPackage };
