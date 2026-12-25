'use strict';
// Malý klient MQTT přes WebSocket (jen QoS 0). Používá ho server v telefonu i stránka se scénou na GitHubu.
// Telefon a stránka se potkají na veřejných přenosových serverech; obsah je šifrovaný klíčem z odkazu.
(function (root) {
    const SERVERS = ['wss://broker.emqx.io:8084/mqtt', 'wss://broker.hivemq.com:8884/mqtt', 'wss://test.mosquitto.org:8081/mqtt'];
    const ascii = (s) => Uint8Array.from(s, c => c.charCodeAt(0) & 127);
    const join = (...a) => { const o = new Uint8Array(a.reduce((n, x) => n + x.length, 0)); let i = 0; for (const x of a) { o.set(x, i); i += x.length; } return o; };
    const str = (s) => { const b = ascii(s); return join([b.length >> 8, b.length & 255], b); };
    function packet(head, body) { const l = []; let n = body.length; do { let b = n % 128; n = Math.floor(n / 128); if (n) b |= 128; l.push(b); } while (n); return join([head], l, body); }
    // o = { WS, url, topic (odkud číst), onMessage(Uint8Array), onState(bool) } → { send(topic, bytes), close(), ok }
    function connect(o) {
        const me = { ok: false, send() { return false; }, close() { } }; const S = { tries: 0, drops: 0, err: '', since: Date.now() }; let ws = null, dead = false, wait = 2000, ping = 0, timer = 0, heard = 0;
        const state = (v) => { if (me.ok !== v) { me.ok = v; S.since = Date.now(); if (!v) S.drops++; if (o.onState) o.onState(v); } };
        function open() {
            let buf = new Uint8Array(0), over = false; S.tries++;
            const fail = (why) => { if (over) return; over = true; S.err = String((why && (why.message || why.code)) || why || 'spojení se zavřelo').slice(0, 120); clearInterval(ping); state(false); try { ws.close(); } catch (e) { } if (!dead) { timer = setTimeout(open, wait + Math.random() * 1000); wait = Math.min(wait * 1.7, 60000); } };
            try { ws = new o.WS(o.url, ['mqtt']); } catch (e) { return fail(e); }
            ws.binaryType = 'arraybuffer';
            const limit = setTimeout(() => { if (!me.ok) fail('neozval se do 15 s'); }, 15000); if (limit.unref) limit.unref();
            ws.onopen = () => { const id = 'kl' + Math.random().toString(36).slice(2, 14); ws.send(packet(0x10, join(str('MQTT'), [4, 2, 0, 60], str(id)))); };
            ws.onmessage = (e) => {
                heard = Date.now(); buf = join(buf, new Uint8Array(e.data)); if (buf.length > 3e6) return fail();
                for (;;) {
                    let i = 1, m = 1, len = 0, b; if (buf.length < 2) return;
                    do { if (i >= buf.length) return; b = buf[i++]; len += (b & 127) * m; m *= 128; } while (b & 128 && i < 5);
                    if (buf.length < i + len) return;
                    const type = buf[0] >> 4, qos = (buf[0] >> 1) & 3, body = buf.slice(i, i + len); buf = buf.slice(i + len);
                    if (type === 2) { if (body[1] !== 0) return fail('odmítl přihlášení (' + body[1] + ')'); ws.send(packet(0x82, join([0, 1], str(o.topic), [0]))); }
                    else if (type === 9) { wait = 2000; clearTimeout(limit); clearInterval(ping); ping = setInterval(() => { if (Date.now() - heard > 75000) return fail('přestal odpovídat'); try { ws.send(new Uint8Array([0xC0, 0])); } catch (x) { fail(); } }, 25000); if (ping.unref) ping.unref(); state(true); }
                    else if (type === 3) { const t = body[0] * 256 + body[1]; try { o.onMessage(body.slice(2 + t + (qos ? 2 : 0))); } catch (x) { } }
                }
            };
            ws.onclose = fail; ws.onerror = fail;
        }
        me.send = (topic, bytes) => { if (!me.ok || ws.readyState !== 1 || ws.bufferedAmount > 2e6) return false; try { ws.send(packet(0x30, join(str(topic), bytes))); return true; } catch (e) { return false; } };
        // pro diagnostiku: který server běží, kolikrát vypadl a proč
        me.stat = () => ({ server: o.url.replace(/^wss?:\/\/([^:/]+).*/, '$1'), ok: me.ok, sekund: Math.round((Date.now() - S.since) / 1000), pokusu: S.tries, vypadku: S.drops, chyba: me.ok ? '' : S.err });
        me.close = () => { dead = true; clearTimeout(timer); clearInterval(ping); state(false); try { ws.close(); } catch (e) { } };
        open(); return me;
    }
    const api = { SERVERS, connect };
    if (typeof module === 'object' && module.exports) module.exports = api; else root.PRENOS = api;
})(typeof self === 'object' ? self : this);
