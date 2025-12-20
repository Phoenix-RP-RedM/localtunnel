/* eslint-disable consistent-return, no-underscore-dangle */

/**
 * Tunnel - Main client class for localtunnel connections
 * 
 * This class manages the tunnel lifecycle: registration with the server,
 * establishing connections, and handling reconnection logic.
 * 
 * @module lib/Tunnel
 */

const { URL } = require('url');
const { EventEmitter } = require('events');
const axios = require('axios');
const debug = require('debug')('localtunnel:client');

const TunnelCluster = require('./TunnelCluster');

/**
 * Manages a localtunnel session
 * 
 * @class Tunnel
 * @extends EventEmitter
 * @emits url - When tunnel URL is available
 * @emits request - When an HTTP request is received
 * @emits error - When an error occurs
 * @emits close - When tunnel is closed
 */
module.exports = class Tunnel extends EventEmitter {
  /**
   * Creates a new Tunnel instance
   * 
   * @param {Object} opts - Configuration options
   * @param {string} [opts.host='https://localtunnel.me'] - Tunnel server URL
   * @param {number} opts.port - Local port to tunnel
   * @param {string} [opts.subdomain] - Requested subdomain
   * @param {string} [opts.local_host] - Local hostname
   * @param {boolean} [opts.local_https=false] - Whether local server uses HTTPS
   * @param {string} [opts.local_cert] - Path to local HTTPS certificate
   * @param {string} [opts.local_key] - Path to local HTTPS key
   * @param {string} [opts.local_ca] - Path to local HTTPS CA
   * @param {boolean} [opts.allow_invalid_cert=false] - Allow invalid certificates
   * @param {boolean} [opts.keep_alive=true] - Keep tunnel connections alive
   */
  constructor(opts = {}) {
    super(opts);
    this.opts = opts;
    
    /**
     * Whether the tunnel has been closed
     * @type {boolean}
     */
    this.closed = false;
    
    if (!this.opts.host) {
      this.opts.host = 'https://localtunnel.me';
    }
  }

  /**
   * Parses server response and creates connection info object
   * 
   * @param {Object} body - Response from tunnel server
   * @param {string} body.id - Assigned tunnel ID (subdomain)
   * @param {string} [body.ip] - Server IP address
   * @param {number} body.port - Server port for tunnel connections
   * @param {string} body.url - Public tunnel URL
   * @param {string} [body.cached_url] - Cached URL (for proxy servers)
   * @param {number} [body.max_conn_count=1] - Maximum concurrent connections
   * @returns {Object} Connection configuration object
   * @private
   */
  _getInfo(body) {
    /* eslint-disable camelcase */
    const { id, ip, port, url, cached_url, max_conn_count } = body;
    const { host, port: local_port, local_host, keep_alive } = this.opts;
    const { local_https, local_cert, local_key, local_ca, allow_invalid_cert } = this.opts;
    
    // Use WHATWG URL API instead of deprecated url.parse()
    const hostUrl = new URL(host);
    
    return {
      name: id,
      url,
      cached_url,
      max_conn: max_conn_count || 1,
      remote_host: hostUrl.hostname,
      remote_ip: ip,
      remote_port: port,
      local_port,
      local_host,
      local_https,
      local_cert,
      local_key,
      local_ca,
      allow_invalid_cert,
      keep_alive,  // Pass keep-alive option to TunnelCluster
    };
    /* eslint-enable camelcase */
  }

  // initialize connection
  // callback with connection info
  _init(cb) {
    const opt = this.opts;
    const getInfo = this._getInfo.bind(this);

    const params = {
      responseType: 'json',
    };

    const baseUri = `${opt.host}/`;
    // no subdomain at first, maybe use requested domain
    const assignedDomain = opt.subdomain;
    // where to quest
    const uri = baseUri + (assignedDomain || '?new');

    (function getUrl() {
      axios
        .get(uri, params)
        .then(res => {
          const body = res.data;
          debug('got tunnel information', res.data);
          if (res.status !== 200) {
            const err = new Error(
              (body && body.message) || 'localtunnel server returned an error, please try again'
            );
            return cb(err);
          }
          cb(null, getInfo(body));
        })
        .catch(err => {
          debug(`tunnel server offline: ${err.message}, retry 1s`);
          return setTimeout(getUrl, 1000);
        });
    })();
  }

  /**
   * Establishes the tunnel connection pool
   * 
   * Creates and maintains the specified number of tunnel connections.
   * When a connection dies, it's automatically replaced.
   * 
   * @param {Object} info - Connection information from server
   * @private
   */
  _establish(info) {
    // increase max event listeners so that localtunnel consumers don't get
    // warning messages as soon as they setup even one listener. See #71
    this.setMaxListeners(info.max_conn + (EventEmitter.defaultMaxListeners || 10));

    this.tunnelCluster = new TunnelCluster(info);

    // only emit the url the first time
    this.tunnelCluster.once('open', () => {
      this.emit('url', info.url);
    });

    // re-emit socket error
    this.tunnelCluster.on('error', err => {
      debug('got socket error', err.message);
      this.emit('error', err);
    });

    let tunnelCount = 0;
    
    /**
     * Track sockets being created to avoid duplicates
     * @type {number}
     */
    let tunnelsBeingCreated = 0;

    // track open count
    this.tunnelCluster.on('open', tunnel => {
      tunnelCount++;
      tunnelsBeingCreated--; // ✅ Decrement when actually connected
      debug('tunnel open [total: %d / target: %d, creating: %d]', 
        tunnelCount, info.max_conn, tunnelsBeingCreated);

      const closeHandler = () => {
        tunnel.destroy();
      };

      if (this.closed) {
        return closeHandler();
      }

      this.once('close', closeHandler);
      tunnel.once('close', () => {
        this.removeListener('close', closeHandler);
      });
    });

    // ===== CRITICAL: Automatic socket replacement =====
    // When a tunnel dies, IMMEDIATELY create a replacement
    // This maintains the pool size at all times
    this.tunnelCluster.on('dead', () => {
      tunnelCount--;
      
      // ✅ If tunnel failed before connecting, also decrement creating counter
      if (tunnelsBeingCreated > 0) {
        tunnelsBeingCreated--;
      }
      
      debug('tunnel dead [total: %d / target: %d, creating: %d]', 
        tunnelCount, info.max_conn, tunnelsBeingCreated);
      
      if (this.closed) {
        return;
      }
      
      // ✅ CRITICAL: Create replacement socket IMMEDIATELY
      // Don't wait for maintenance interval
      debug('creating replacement socket immediately');
      tunnelsBeingCreated++; // ✅ Track that we're creating one
      this.tunnelCluster.open();
    });

    this.tunnelCluster.on('request', req => {
      this.emit('request', req);
    });

    // establish initial pool of tunnels
    debug('establishing initial pool of %d tunnels', info.max_conn);
    for (let count = 0; count < info.max_conn; ++count) {
      tunnelsBeingCreated++; // ✅ Track initial creation
      this.tunnelCluster.open();
    }

    // ✅ NEW: Health check to maintain pool size
    // Check every 30 seconds and replace dead tunnels
    this._healthCheckInterval = setInterval(() => {
      if (this.closed) {
        clearInterval(this._healthCheckInterval);
        return;
      }

      // ✅ CRITICAL: Account for sockets being created
      const totalSockets = tunnelCount + tunnelsBeingCreated;
      const deficit = info.max_conn - totalSockets;
      
      if (deficit > 0) {
        debug('health check: %d tunnels missing (active: %d, creating: %d, target: %d)', 
          deficit, tunnelCount, tunnelsBeingCreated, info.max_conn);
        
        for (let i = 0; i < deficit; i++) {
          tunnelsBeingCreated++; // ✅ Track creation
          this.tunnelCluster.open();
        }
      } else {
        debug('health check: pool healthy (active: %d, creating: %d, target: %d)',
          tunnelCount, tunnelsBeingCreated, info.max_conn);
      }
    }, 8_000); // Check every 8 seconds

    // Don't prevent process exit
    this._healthCheckInterval.unref();
  }

  open(cb) {
    this._init((err, info) => {
      if (err) {
        return cb(err);
      }

      this.clientId = info.name;
      this.url = info.url;

      // `cached_url` is only returned by proxy servers that support resource caching.
      if (info.cached_url) {
        this.cachedUrl = info.cached_url;
      }

      this._establish(info);
      cb();
    });
  }

  /**
   * Closes the tunnel and all connections
   * 
   * @returns {void}
   */
  close() {
    this.closed = true;
    
    if (this._healthCheckInterval) {
      clearInterval(this._healthCheckInterval);
      this._healthCheckInterval = null;
    }
    
    if (this.tunnelCluster) {
      this.tunnelCluster.close();
    }
    
    this.emit('close');
  }
};
