const CACHE = 'heirloom-v4';
const STATIC = [
  '/',
  '/marketplace',
  '/sell',
  '/goodkit-marketplace.html',
  '/goodkit-seller-portal.html',
  '/index.html',
  '/manifest.json',
  '/icon-192.png',
  '/icon-512.png'
];

self.addEventListener('install', e => {
  e.waitUntil(
    caches.open(CACHE).then(c => c.addAll(STATIC)).then(() => self.skipWaiting())
  );
});

self.addEventListener('activate', e => {
  e.waitUntil(
    caches.keys().then(keys =>
      Promise.all(keys.filter(k => k !== CACHE).map(k => caches.delete(k)))
    ).then(() => self.clients.claim())
  );
});

self.addEventListener('fetch', e => {
  const url = new URL(e.request.url);

  // Always network-first for API calls
  if (url.hostname === 'api.heirloomtrades.com' || url.pathname.startsWith('/api/')) {
    e.respondWith(fetch(e.request).catch(() => new Response('{"error":"offline"}', { headers: { 'Content-Type': 'application/json' } })));
    return;
  }

  // Cache-first for static assets, network-first for HTML navigation
  if (e.request.mode === 'navigate') {
    e.respondWith(
      fetch(e.request).catch(() => caches.match('/') )
    );
    return;
  }

  // Only cache this site's static files. Listings, portal data and checkout always go to the
  // network, so prices and order status are never served stale.
  const isStatic = url.origin === self.location.origin && e.request.method === 'GET' &&
    (/\.(png|jpe?g|webp|gif|svg|ico|css|woff2?|ttf)$/i.test(url.pathname) || url.pathname.startsWith('/img/') || url.pathname === '/manifest.json');
  if (!isStatic) return;

  e.respondWith(
    caches.match(e.request).then(cached => cached || fetch(e.request).then(res => {
      if (res.ok && e.request.method === 'GET') {
        const clone = res.clone();
        caches.open(CACHE).then(c => c.put(e.request, clone));
      }
      return res;
    }))
  );
});
