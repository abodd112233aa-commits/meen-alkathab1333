/* طبقة الاتصال عبر Firebase Realtime Database.
   شاشة العرض هي التي تدير اللعبة (MK.Hub)، والجوالات ترسل أوامرها لها وتستقبل ما يخصها فقط.
   المسارات:  mk/host            شاشة العرض المفتوحة حالياً
              mk/presence/CID    الأجهزة المتصلة
              mk/up              أوامر اللاعبين (يقرأها المضيف ثم يحذفها)
              mk/down/CID        ردود وشاشة جهاز واحد
   البيانات تُحفظ كنص JSON لأن Firebase يحذف القوائم الفارغة والقيم null. */
(function () {
  'use strict';
  const TIMEOUT = 8000;
  const ROOM = '1000';                       // غرفة واحدة دائمة
  const HOST_KEY = 'mk:room';
  const randomId = () => Array.from(crypto.getRandomValues(new Uint32Array(3)), n => n.toString(36)).join('');
  const parse = s => { try { return JSON.parse(s); } catch (e) { return null; } };
  const within = promise => Promise.race([promise, new Promise((_, no) => setTimeout(() => no(new Error('timeout')), TIMEOUT))]);

  class FirebaseTransport {
    constructor(databaseURL, questions) {
      window.firebase.initializeApp({ databaseURL });
      const db = window.firebase.database();
      this.root = db.ref('mk');
      this.info = db.ref('.info/connected');
      this.questions = questions;
      this.onState = () => {}; this.onReconnect = () => {}; this.onTakeover = () => {};
      this.cid = randomId();
      this.hub = null;
      this.pending = new Map(); this.n = 0; this.seq = 0;
      this.last = new Map();                 // المضيف: آخر شاشة أُرسلت لكل جهاز
      this.joined = null; this.hosting = null;
      this.backlog = [];                     // أوامر وصلت قبل ما تجهز الغرفة
    }

    /* ---------- جهاز اللاعب ---------- */
    connect() {
      if (this.joined) return this.joined;
      const presence = this.root.child('presence/' + this.cid), down = this.root.child('down/' + this.cid);
      let times = 0, hostSeen = null, hostGone = false;
      this.joined = within(new Promise((resolve, reject) => {
        this.info.on('value', async snap => {
          if (!snap.val()) return;
          try {
            await Promise.all([presence.onDisconnect().remove(), down.onDisconnect().remove()]);
            await presence.set(true);
          } catch (e) { return reject(e); }
          resolve();
          if (times++) this.onReconnect();
        });
      }));
      down.child('state').on('value', snap => { const v = parse(snap.val()); if (v) this.onState(v); });
      down.child('res').on('child_added', snap => {
        const done = this.pending.get(snap.key);
        if (done) { this.pending.delete(snap.key); done(parse(snap.val())); }
        snap.ref.remove();
      });
      // شاشة العرض رجعت أو تغيّرت: نطلب شاشتنا من جديد
      this.root.child('host/id').on('value', snap => {
        const id = snap.val();
        if (!id) { hostGone = hostSeen !== null; return; }
        if (hostSeen !== null && (hostGone || id !== hostSeen)) this.onReconnect();
        hostSeen = id; hostGone = false;
      }, e => console.warn(e));
      return this.joined;
    }

    async request(type, data) {
      if (type.startsWith('host:')) return this.hostRequest(type, data);
      const closed = { ok: false, offline: true, error: 'شاشة العرض مو مفتوحة. افتحوها على التلفزيون وحاول مرة ثانية' };
      const failed = { ok: false, offline: true, error: 'تعذّر الاتصال. تأكد من الإنترنت وحاول مرة ثانية' };
      const rid = this.cid + '-' + (++this.n);
      try {
        await this.connect();
        const host = await within(this.root.child('host/id').once('value'));
        if (!host.val()) return closed;
        const answer = new Promise(resolve => {
          this.pending.set(rid, resolve);
          setTimeout(() => { if (this.pending.delete(rid)) resolve(closed); }, TIMEOUT);
        });
        await within(this.root.child('up').push({ cid: this.cid, rid, type, data: JSON.stringify(data) }));
        return await answer;
      } catch (e) {
        console.warn(e);
        this.pending.delete(rid);
        return failed;
      }
    }

    /* ---------- شاشة العرض ---------- */
    becomeHost() {
      if (this.hub) return;
      this.hub = new window.MK.Hub({
        questions: this.questions,
        fixedCode: ROOM,
        send: (cid, view) => this.deliver(cid, view),
        // sessionStorage خاص بتبويب المضيف: يسترجع اللعبة بعد تحديث الصفحة
        onSave: room => { try { sessionStorage.setItem(HOST_KEY, JSON.stringify(room.s)); } catch (e) {} },
      });
      try {
        const snap = JSON.parse(sessionStorage.getItem(HOST_KEY));
        if (snap) this.hub.addRoom(window.MK.Room.restore(snap, this.questions, r => this.hub.publish(r)));
      } catch (e) {}
    }
    async hostRequest(type, data) {
      try {
        if (type === 'host:create' || type === 'host:resume') await this.openRoom();
        const result = this.hub.handle(this.cid, type, data);
        if (this.hub.rooms.size) this.backlog.splice(0).forEach(m => this.receive(m));
        return result;
      } catch (e) {
        console.error(e);
        return { ok: false, offline: true, error: 'تعذّر الاتصال بـ Firebase. تأكد من الإنترنت، والرابط في config.js، والقواعد (Rules)' };
      }
    }
    openRoom() {
      if (this.hosting) return this.hosting;
      const host = this.root.child('host'), up = this.root.child('up');
      const me = { id: this.cid };
      let claimed = false, over = false;
      const takeover = () => {
        if (over) return;
        over = true;
        host.onDisconnect().cancel();
        up.off();
        for (const room of this.hub.rooms.values()) room.destroy();
        this.hub.rooms.clear();
        this.onTakeover();
      };
      const claim = async () => {
        await host.onDisconnect().remove();
        await host.set(me);
      };
      this.hosting = within((async () => {
        await new Promise(resolve => {
          const ready = snap => { if (snap.val()) { this.info.off('value', ready); resolve(); } };
          this.info.on('value', ready);
        });
        // نمسح الأوامر القديمة قبل ما نعلن وجودنا، حتى لا نمسح أوامر وصلت بعده
        await up.remove();
        up.on('child_added', snap => { const m = snap.val(); snap.ref.remove(); if (!over) this.receive(m); });
        this.root.child('presence').on('child_removed', snap => {
          if (over) return;
          this.hub.disconnect(snap.key);
          this.last.delete(snap.key);
          this.root.child('down/' + snap.key).remove();
        });
        await claim();                        // آخر شاشة تُفتح هي اللي تدير اللعبة
        claimed = true;
        host.on('value', snap => {
          const current = snap.val();
          if (!claimed || over) return;
          if (!current) claim().catch(e => console.warn(e));
          else if (current.id !== this.cid) takeover();
        });
        // بعد انقطاع الإنترنت: نرجع مضيفين فقط إذا ما أخذت مكاننا شاشة ثانية
        let first = true;
        this.info.on('value', async snap => {
          if (first) { first = false; return; }
          if (!snap.val() || over) return;
          claimed = false;
          try {
            const now = (await host.once('value')).val();
            if (now && now.id !== this.cid) return takeover();
            await claim();
            claimed = true;
          } catch (e) { console.warn(e); }
        });
      })());
      this.hosting.catch(() => { this.hosting = null; });
      return this.hosting;
    }
    receive(m) {
      if (!this.hub.rooms.size) return this.backlog.push(m);
      // من الشبكة نقبل أوامر اللاعبين فقط
      if (!m || !/^player:/.test(m.type) || !/^[a-z0-9]{6,40}$/.test(m.cid) || !/^[a-z0-9]{6,40}-\d{1,9}$/.test(m.rid)) return;
      const data = parse(m.data);
      if (!data || String(data.code) !== ROOM) return;
      if (m.type === 'player:join' || m.type === 'player:resume') this.last.delete(m.cid);
      const res = this.hub.handle(m.cid, m.type, data);
      this.root.child(`down/${m.cid}/res/${m.rid}`).set(JSON.stringify(res)).catch(e => console.warn(e));
    }
    deliver(cid, view) {
      if (cid === this.cid) return queueMicrotask(() => this.onState(view));
      // لا نرسل شاشة لم تتغير. العدّاد لا يُحسب تغييراً
      const key = JSON.stringify({ ...view, remaining: 0, wait: 0 });
      if (this.last.get(cid) === key) return;
      this.last.set(cid, key);
      // seq: حتى يوصل التنبيه للجوال ولو كانت الشاشة نفسها
      this.root.child(`down/${cid}/state`).set(JSON.stringify({ ...view, seq: ++this.seq })).catch(e => console.warn(e));
    }
  }

  window.MKTransport = FirebaseTransport;
  window.MKRoom = ROOM;
})();
