/**
 * TunnelCluster - Manages tunnel connections with automatic replacement
 * 
 * Simple approach: Each socket serves requests until it closes naturally,
 * then Tunnel.js automatically creates a replacement to maintain pool size.
 * 
 * @module lib/TunnelCluster
 */

const { EventEmitter } = require('events');
const debug = require('debug')('localtunnel:client');
const fs = require('fs');
const net = require('net');
const tls = require('tls');

const HeaderHostTransformer = require('./HeaderHostTransformer');

module.exports = class TunnelCluster extends EventEmitter {
  constructor(opts = {}) {
    super(opts);
    this.opts = opts;
  }

  open() {
    const opt = this.opts;

    const remoteHostOrIp = opt.remote_ip || opt.remote_host;
    const remotePort = opt.remote_port;
    const localHost = opt.local_host || 'localhost';
    const localPort = opt.local_port;
    const localProtocol = opt.local_https ? 'https' : 'http';
    const allowInvalidCert = opt.allow_invalid_cert;

    debug(
      'establishing tunnel %s://%s:%s <> %s:%s',
      localProtocol,
      localHost,
      localPort,
      remoteHostOrIp,
      remotePort
    );

    // Connection to localtunnel server
    const remote = net.connect({
      host: remoteHostOrIp,
      port: remotePort,
    });

    // ===== CRITICAL: Keep-Alive Settings =====
    remote.setKeepAlive(true, 30_000); // TCP probes every 30s
    remote.setTimeout(0); // No idle timeout
    remote.setNoDelay(true); // Faster response

    remote.on('error', err => {
      debug('got remote connection error', err.message);

      if (err.code === 'ECONNREFUSED') {
        this.emit(
          'error',
          new Error(
            `connection refused: ${remoteHostOrIp}:${remotePort} (check your firewall settings)`
          )
        );
      }

      remote.end();
    });

    // ===== CRITICAL: Listen for remote close ONCE at the beginning =====
    remote.on('close', () => {
      debug('remote socket closed - emitting dead');
      this.emit('dead');
    });

    // ✅ NEW: Proactive socket refresh every 4 minutes
    // This prevents sockets from becoming stale after local server timeout
    const refreshInterval = setInterval(() => {
      if (remote.destroyed) {
        clearInterval(refreshInterval);
        return;
      }

      debug('proactive socket refresh - destroying to force recreation');
      remote.destroy(); // This will trigger 'close' event and 'dead' emission
      clearInterval(refreshInterval);
    }, 10_000);

    // Don't prevent process exit
    refreshInterval.unref();

    const connLocal = () => {
      if (remote.destroyed) {
        debug('remote destroyed');
        this.emit('dead');
        return;
      }

      debug('connecting locally to %s://%s:%d', localProtocol, localHost, localPort);
      remote.pause();

      if (allowInvalidCert) {
        debug('allowing invalid certificates');
      }

      const getLocalCertOpts = () =>
        allowInvalidCert
          ? { rejectUnauthorized: false }
          : {
              cert: fs.readFileSync(opt.local_cert),
              key: fs.readFileSync(opt.local_key),
              ca: opt.local_ca ? [fs.readFileSync(opt.local_ca)] : undefined,
            };

      // connection to local http server
      const local = opt.local_https
        ? tls.connect({ host: localHost, port: localPort, ...getLocalCertOpts() })
        : net.connect({ host: localHost, port: localPort });

      local.once('error', err => {
        debug('local error %s', err.message);
        local.end();

        if (err.code !== 'ECONNREFUSED' && err.code !== 'ECONNRESET') {
          return remote.end();
        }

        // retrying connection to local server
        setTimeout(connLocal, 1000);
      });

      local.once('connect', () => {
        debug('connected locally');
        remote.resume();

        let stream = remote;

        if (opt.local_host) {
          debug('transform Host header to %s', opt.local_host);
          stream = remote.pipe(new HeaderHostTransformer({ host: opt.local_host }));
        }

        // Standard pipe - sockets will close after request completes
        // Tunnel.js will automatically create replacements
        stream.pipe(local).pipe(remote);
      });
    };

    // tunnel is considered open when remote connects
    remote.once('connect', () => {
      this.emit('open', remote);
      connLocal();
    });
  }
};
