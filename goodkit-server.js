require('dotenv').config();
const express = require('express');
const cors = require('cors');
const rateLimit = require('express-rate-limit');
const stripe = require('stripe')(process.env.STRIPE_SECRET_KEY);
const Database = require('better-sqlite3');
const multer = require('multer');
const path = require('path');
const fs = require('fs');
const https = require('https');
const { v4: uuidv4 } = require('uuid');
const { Resend } = require('resend');
const { S3Client, PutObjectCommand, ListObjectsV2Command } = require('@aws-sdk/client-s3');

const SHIPPO_API_KEY = process.env.SHIPPO_API_KEY || '';

// Shippo REST helper — returns parsed JSON or throws
function shippoRequest(method, endpoint, body) {
  return new Promise((resolve, reject) => {
    const payload = body ? JSON.stringify(body) : null;
    const req = https.request({
      hostname: 'api.goshippo.com',
      path: endpoint,
      method,
      headers: {
        'Authorization': `ShippoToken ${SHIPPO_API_KEY}`,
        'Content-Type': 'application/json',
        ...(payload ? { 'Content-Length': Buffer.byteLength(payload) } : {})
      }
    }, res => {
      let data = '';
      res.on('data', c => data += c);
      res.on('end', () => {
        try { resolve(JSON.parse(data)); }
        catch(e) { reject(new Error('Shippo parse error: ' + data)); }
      });
    });
    req.on('error', reject);
    if (payload) req.write(payload);
    req.end();
  });
}

// insuredValueCents: declared value insured through Shippo's built-in coverage (extra.insurance).
// signature: adds carrier signature confirmation. parcel: packed box size from the seller.
// Throws if insurance was requested but the chosen rate does not carry it, unless allowUninsured.
async function createShippingLabel({ fromAddress, toAddress, weightOz, listingTitle, parcel, insuredValueCents, contentDesc, signature, allowUninsured }) {
  const extra = {};
  if (insuredValueCents > 0) {
    extra.insurance = {
      amount:   (insuredValueCents / 100).toFixed(2),
      currency: 'USD',
      content:  (contentDesc || listingTitle || 'Art object').slice(0, 100)
    };
  }
  if (signature) extra.signature_confirmation = 'STANDARD';

  // Create shipment and buy cheapest USPS rate
  const shipment = await shippoRequest('POST', '/shipments/', {
    address_from: fromAddress,
    address_to: toAddress,
    parcels: [{
      length: String(parcel?.length || 12), width: String(parcel?.width || 10), height: String(parcel?.height || 6),
      distance_unit: 'in',
      weight: Math.max(weightOz / 16, 0.1).toFixed(2),
      mass_unit: 'lb'
    }],
    ...(Object.keys(extra).length ? { extra } : {}),
    async: false
  });

  if (!shipment.rates || !shipment.rates.length) throw new Error('No shipping rates returned from Shippo');

  // Pick cheapest USPS rate; fall back to overall cheapest
  const uspsRates = shipment.rates.filter(r => r.provider === 'USPS');
  const rates = uspsRates.length ? uspsRates : shipment.rates;
  rates.sort((a, b) => parseFloat(a.amount) - parseFloat(b.amount));
  const cheapest = rates[0];

  // Shippo reports the insurance fee on each rate as included_insurance_price.
  // If we asked for insurance and the rate does not show it, stop before buying the label.
  const insuranceCost = parseFloat(cheapest.included_insurance_price || 0) || 0;
  if (insuredValueCents > 0 && insuranceCost <= 0 && !allowUninsured) {
    throw new Error('Insurance was requested but the rate did not include it. Label not purchased.');
  }

  // Purchase label
  const transaction = await shippoRequest('POST', '/transactions/', {
    rate: cheapest.object_id,
    label_file_type: 'PDF',
    async: false
  });

  if (transaction.status !== 'SUCCESS') {
    throw new Error('Label purchase failed: ' + (transaction.messages?.[0]?.text || transaction.status));
  }

  // Register a tracker so Shippo fires track_updated webhooks to us
  let trackerObjectId = null;
  try {
    const tracker = await shippoRequest('POST', '/trackers/', {
      tracking_number: transaction.tracking_number,
      carrier: cheapest.provider.toLowerCase()
    });
    trackerObjectId = tracker.object_id || null;
  } catch(te) { console.warn('[Shippo] Tracker registration failed:', te.message); }

  return {
    labelUrl:       transaction.label_url,
    trackingNumber: transaction.tracking_number,
    trackingUrl:    transaction.tracking_url_provider,
    carrier:        cheapest.provider,
    service:        cheapest.servicelevel?.name || cheapest.servicelevel_name,
    rate:           cheapest.amount,
    insuranceCost,
    insured:        insuredValueCents > 0 && insuranceCost > 0,
    signature:      !!signature,
    trackerObjectId
  };
}

const app = express();
const PORT = process.env.PORT || 3000;
const BASE_URL = process.env.BASE_URL || 'https://heirloomtrades.com';
const resend = new Resend(process.env.RESEND_API_KEY);
const MAIL_DOMAIN = (BASE_URL.replace(/^https?:\/\//, '').replace(/^www\./, '').split('/')[0]) || 'heirloomtrades.com';
const FROM_EMAIL = process.env.FROM_EMAIL || ('marketplace@' + MAIL_DOMAIN);
const SUPPORT_EMAIL = process.env.SUPPORT_EMAIL || ('hello@' + MAIL_DOMAIN);
const NOTIFY_EMAIL = process.env.NOTIFY_EMAIL || SUPPORT_EMAIL;

const r2 = new S3Client({
  region: 'auto',
  endpoint: process.env.R2_ENDPOINT || 'https://placeholder.r2.cloudflarestorage.com',
  credentials: {
    accessKeyId:     process.env.R2_ACCESS_KEY_ID     || 'placeholder',
    secretAccessKey: process.env.R2_SECRET_ACCESS_KEY || 'placeholder'
  }
});
const R2_BUCKET = process.env.R2_BUCKET || 'goodkit-marketplace-backups';
const R2_ENABLED = !!(process.env.R2_ENDPOINT && process.env.R2_ACCESS_KEY_ID && process.env.R2_SECRET_ACCESS_KEY);

const DB_PATH = process.env.DB_PATH || './marketplace.db';
const db = new Database(DB_PATH);
try {
  const _abs = path.resolve(DB_PATH);
  const _up = path.resolve(process.env.UPLOAD_DIR || './uploads');
  console.log('[storage] database: ' + _abs + ' | uploads: ' + _up);
  if (!_abs.startsWith('/data') && !process.env.RAILWAY_VOLUME_MOUNT_PATH) console.warn('[storage] WARNING: database is not on a mounted volume. Data will be lost on every deploy. Mount a Railway volume and set DB_PATH=/data/heirloom.db and UPLOAD_DIR=/data/uploads.');
} catch (e) {}

// ── SCHEMA ──────────────────────────────────────────────────────────────────
// Clean P2P schema — no concierge, no staff, no dropoff tiers
// weight_oz is used to select prepaid shipping label tier at checkout
db.exec(`
  CREATE TABLE IF NOT EXISTS listings (
    id TEXT PRIMARY KEY,
    seller_name TEXT,
    seller_email TEXT,
    stripe_account_id TEXT,
    title TEXT,
    category TEXT,
    description TEXT,
    condition TEXT,
    price INTEGER,
    weight_oz INTEGER DEFAULT 0,
    photos TEXT DEFAULT '[]',
    shipping_estimate INTEGER DEFAULT 0,
    status TEXT DEFAULT 'approved',
    view_count INTEGER DEFAULT 0,
    created_at TEXT DEFAULT (datetime('now')),
    sold_at TEXT
  );
  CREATE TABLE IF NOT EXISTS sales (
    id TEXT PRIMARY KEY,
    listing_id TEXT,
    buyer_email TEXT,
    payment_intent_id TEXT,
    amount INTEGER,
    seller_payout INTEGER,
    platform_payout INTEGER,
    delivery_type TEXT,
    label_tier TEXT,
    label_cost INTEGER DEFAULT 0,
    status TEXT DEFAULT 'pending',
    created_at TEXT DEFAULT (datetime('now'))
  );
  CREATE TABLE IF NOT EXISTS seller_sessions (
    id TEXT PRIMARY KEY,
    email TEXT NOT NULL,
    token TEXT NOT NULL UNIQUE,
    role TEXT DEFAULT 'seller',
    expires_at TEXT NOT NULL,
    used INTEGER DEFAULT 0,
    created_at TEXT DEFAULT (datetime('now'))
  );
  CREATE TABLE IF NOT EXISTS offers (
    id TEXT PRIMARY KEY,
    listing_id TEXT NOT NULL,
    buyer_name TEXT,
    buyer_email TEXT NOT NULL,
    amount INTEGER NOT NULL,
    message TEXT,
    status TEXT DEFAULT 'pending',
    counter_amount INTEGER,
    counter_message TEXT,
    created_at TEXT DEFAULT (datetime('now')),
    updated_at TEXT DEFAULT (datetime('now'))
  );
  CREATE TABLE IF NOT EXISTS messages (
    id TEXT PRIMARY KEY,
    listing_id TEXT NOT NULL,
    offer_id TEXT,
    from_email TEXT NOT NULL,
    from_name TEXT,
    from_role TEXT NOT NULL,
    body TEXT NOT NULL,
    created_at TEXT DEFAULT (datetime('now'))
  );
  CREATE TABLE IF NOT EXISTS listing_alerts (
    id TEXT PRIMARY KEY,
    email TEXT NOT NULL,
    category TEXT,
    max_price INTEGER,
    condition TEXT,
    active INTEGER DEFAULT 1,
    unsubscribe_token TEXT NOT NULL,
    created_at TEXT DEFAULT (datetime('now'))
  );
`);

// Safe migrations for existing DBs
[
  `ALTER TABLE listings ADD COLUMN view_count INTEGER DEFAULT 0`,
  `ALTER TABLE listings ADD COLUMN weight_oz INTEGER DEFAULT 0`,
  `ALTER TABLE sales ADD COLUMN label_tier TEXT`,
  `ALTER TABLE sales ADD COLUMN label_cost INTEGER DEFAULT 0`,
  `ALTER TABLE sales ADD COLUMN platform_payout INTEGER DEFAULT 0`,
  `ALTER TABLE seller_sessions ADD COLUMN role TEXT DEFAULT 'seller'`,
  `ALTER TABLE listings ADD COLUMN size TEXT DEFAULT ''`,
  `ALTER TABLE seller_sessions ADD COLUMN stripe_account_id TEXT`,
  // Shippo shipping additions
  `ALTER TABLE seller_sessions ADD COLUMN ship_name TEXT`,
  `ALTER TABLE seller_sessions ADD COLUMN ship_street1 TEXT`,
  `ALTER TABLE seller_sessions ADD COLUMN ship_city TEXT`,
  `ALTER TABLE seller_sessions ADD COLUMN ship_state TEXT`,
  `ALTER TABLE seller_sessions ADD COLUMN ship_zip TEXT`,
  `ALTER TABLE seller_sessions ADD COLUMN ship_phone TEXT`,
  `ALTER TABLE sales ADD COLUMN buyer_name TEXT`,
  `ALTER TABLE sales ADD COLUMN buyer_street1 TEXT`,
  `ALTER TABLE sales ADD COLUMN buyer_city TEXT`,
  `ALTER TABLE sales ADD COLUMN buyer_state TEXT`,
  `ALTER TABLE sales ADD COLUMN buyer_zip TEXT`,
  `ALTER TABLE sales ADD COLUMN tracking_number TEXT`,
  `ALTER TABLE sales ADD COLUMN label_url TEXT`,
  `ALTER TABLE sales ADD COLUMN tracking_url TEXT`,
  // SEO: searchable keywords per listing
  `ALTER TABLE listings ADD COLUMN keywords TEXT DEFAULT ''`,
  // CCX: collegiate cycling exchange team code on listings
  `ALTER TABLE listings ADD COLUMN ccx_code TEXT DEFAULT NULL`,
  // CCX: sales ccx fund amount
  `ALTER TABLE sales ADD COLUMN ccx_fund INTEGER DEFAULT 0`,
  `ALTER TABLE sales ADD COLUMN ccx_code TEXT DEFAULT NULL`,
  // Buyer protection: explicit hold window and dispute flag
  `ALTER TABLE sales ADD COLUMN payout_after TEXT DEFAULT NULL`,
  `ALTER TABLE sales ADD COLUMN buyer_flagged INTEGER DEFAULT 0`,
  `ALTER TABLE sales ADD COLUMN flag_reason TEXT DEFAULT NULL`,
  // Listing lifecycle: re-engagement nudge + auto-expire
  `ALTER TABLE listings ADD COLUMN reminded_at TEXT DEFAULT NULL`,
  `ALTER TABLE listings ADD COLUMN final_warned_at TEXT DEFAULT NULL`,
  // Shippo tracking webhook integration
  `ALTER TABLE sales ADD COLUMN shippo_tracker_id TEXT DEFAULT NULL`,
  `ALTER TABLE sales ADD COLUMN delivered_at TEXT DEFAULT NULL`,
  // Giving: 10% of Heirloom's platform fee goes to the Native Arts and Cultures Foundation, tracked per sale (column name kept for DB compatibility)
  `ALTER TABLE sales ADD COLUMN trail_donation INTEGER DEFAULT 0`,
  // Insured shipping: what the buyer was charged, what is insured, and the packed-box record
  `ALTER TABLE sales ADD COLUMN shipping_charged INTEGER DEFAULT 0`,
  `ALTER TABLE sales ADD COLUMN insurance_charged INTEGER DEFAULT 0`,
  `ALTER TABLE sales ADD COLUMN insured_value INTEGER DEFAULT 0`,
  `ALTER TABLE sales ADD COLUMN signature_required INTEGER DEFAULT 0`,
  `ALTER TABLE sales ADD COLUMN packing_photos TEXT DEFAULT NULL`,
  `ALTER TABLE sales ADD COLUMN packing_confirmed_at TEXT DEFAULT NULL`,
  `ALTER TABLE sales ADD COLUMN packed_weight_oz INTEGER DEFAULT NULL`,
  `ALTER TABLE sales ADD COLUMN packed_dims TEXT DEFAULT NULL`,
  `ALTER TABLE sales ADD COLUMN insurance_cost_actual INTEGER DEFAULT NULL`,
  `ALTER TABLE sales ADD COLUMN label_generated_at TEXT DEFAULT NULL`,
].forEach(sql => { try { db.exec(sql); } catch(e) {} });

// Payout + wallet credit migrations
[
  `ALTER TABLE seller_payout_requests ADD COLUMN stripe_transfer_id TEXT DEFAULT NULL`,
  `ALTER TABLE seller_wallet_events ADD COLUMN type TEXT DEFAULT 'credit'`,
].forEach(sql => { try { db.exec(sql); } catch(e) {} });

// Shop consignment migrations
[
  `ALTER TABLE seller_sessions ADD COLUMN account_type TEXT DEFAULT 'individual'`,
  `ALTER TABLE seller_sessions ADD COLUMN shop_slug TEXT DEFAULT NULL`,
  `ALTER TABLE listings ADD COLUMN account_type TEXT DEFAULT 'individual'`,
  `ALTER TABLE listings ADD COLUMN stripe_account_id TEXT DEFAULT NULL`,
  `ALTER TABLE listings ADD COLUMN delivery_type TEXT DEFAULT 'ship'`,
  `ALTER TABLE listings ADD COLUMN allows_pickup INTEGER DEFAULT 0`,
  `ALTER TABLE listings ADD COLUMN community_id TEXT DEFAULT NULL`,
  `ALTER TABLE sales ADD COLUMN sold_at TEXT DEFAULT NULL`,
  `ALTER TABLE listings ADD COLUMN expires_at TEXT DEFAULT NULL`,
  `ALTER TABLE listings ADD COLUMN deactivated_at TEXT DEFAULT NULL`,
].forEach(sql => { try { db.exec(sql); } catch(e) {} });

// Pro athlete / pro consignment / shop wallet migrations
[
  `ALTER TABLE shop_accounts ADD COLUMN shop_type TEXT DEFAULT 'shop'`,
  `ALTER TABLE shop_accounts ADD COLUMN consign_mode INTEGER DEFAULT 0`,
  `ALTER TABLE shop_accounts ADD COLUMN venmo TEXT DEFAULT NULL`,
  `ALTER TABLE shop_accounts ADD COLUMN paypal TEXT DEFAULT NULL`,
  `ALTER TABLE shop_accounts ADD COLUMN bank_routing TEXT DEFAULT NULL`,
  `ALTER TABLE shop_accounts ADD COLUMN bank_account TEXT DEFAULT NULL`,
  `ALTER TABLE shop_accounts ADD COLUMN wallet_balance INTEGER DEFAULT 0`,
  `ALTER TABLE shop_accounts ADD COLUMN total_earned INTEGER DEFAULT 0`,
].forEach(sql => { try { db.exec(sql); } catch(e) {} });

// Shop consign discount migrations
[
  `ALTER TABLE shop_consign_items ADD COLUMN listed_at TEXT DEFAULT NULL`,
  `ALTER TABLE shop_consign_items ADD COLUMN original_list_price INTEGER DEFAULT NULL`,
  `ALTER TABLE listings ADD COLUMN consign_shop_id TEXT DEFAULT NULL`,
].forEach(sql => { try { db.exec(sql); } catch(e) {} });

// Shop consign tables
db.exec(`
  CREATE TABLE IF NOT EXISTS shop_consign_items (
    id TEXT PRIMARY KEY,
    shop_id TEXT NOT NULL,
    item_description TEXT NOT NULL,
    listing_id TEXT,
    sale_price INTEGER,
    shop_payout INTEGER,
    platform_cut INTEGER,
    status TEXT DEFAULT 'pending',
    notes TEXT,
    created_at TEXT DEFAULT (datetime('now'))
  );
  CREATE TABLE IF NOT EXISTS shop_wallet_events (
    id TEXT PRIMARY KEY,
    shop_id TEXT NOT NULL,
    item_id TEXT,
    amount INTEGER NOT NULL,
    type TEXT NOT NULL,
    description TEXT,
    created_at TEXT DEFAULT (datetime('now'))
  );
  CREATE TABLE IF NOT EXISTS shop_payouts (
    id TEXT PRIMARY KEY,
    shop_id TEXT NOT NULL,
    amount INTEGER NOT NULL,
    method TEXT NOT NULL,
    method_detail TEXT,
    notes TEXT,
    status TEXT DEFAULT 'paid',
    paid_at TEXT DEFAULT (datetime('now'))
  );
`);

// Pro consignment athlete profiles + wallet
db.exec(`
  CREATE TABLE IF NOT EXISTS pro_consign_athletes (
    id TEXT PRIMARY KEY,
    name TEXT NOT NULL,
    email TEXT NOT NULL UNIQUE,
    phone TEXT,
    address TEXT,
    city TEXT,
    state TEXT,
    zip TEXT,
    venmo TEXT,
    paypal TEXT,
    bank_routing TEXT,
    bank_account TEXT,
    wallet_balance INTEGER DEFAULT 0,
    total_earned INTEGER DEFAULT 0,
    notes TEXT,
    status TEXT DEFAULT 'active',
    created_at TEXT DEFAULT (datetime('now'))
  );
  CREATE TABLE IF NOT EXISTS pro_consign_wallet_events (
    id TEXT PRIMARY KEY,
    athlete_id TEXT NOT NULL,
    item_id TEXT,
    amount INTEGER NOT NULL,
    type TEXT NOT NULL,
    description TEXT,
    created_at TEXT DEFAULT (datetime('now'))
  );
  CREATE TABLE IF NOT EXISTS pro_consign_payouts (
    id TEXT PRIMARY KEY,
    athlete_id TEXT NOT NULL,
    amount INTEGER NOT NULL,
    method TEXT NOT NULL,
    method_detail TEXT,
    notes TEXT,
    status TEXT DEFAULT 'paid',
    paid_at TEXT DEFAULT (datetime('now'))
  );
`);

// Pro consignment items table — Heirloom posts gear dropped off by local pros
db.exec(`
  CREATE TABLE IF NOT EXISTS pro_consign_items (
    id TEXT PRIMARY KEY,
    athlete_id TEXT,
    athlete_name TEXT NOT NULL,
    athlete_email TEXT NOT NULL,
    athlete_phone TEXT,
    item_description TEXT NOT NULL,
    listing_id TEXT,
    sale_price INTEGER,
    athlete_payout INTEGER,
    platform_cut INTEGER,
    status TEXT DEFAULT 'pending',
    notes TEXT,
    created_at TEXT DEFAULT (datetime('now')),
    paid_at TEXT DEFAULT NULL
  );
`);

// Add athlete_id to existing pro_consign_items if missing
[`ALTER TABLE pro_consign_items ADD COLUMN athlete_id TEXT DEFAULT NULL`]
  .forEach(sql => { try { db.exec(sql); } catch(e) {} });

// Shop accounts table
db.exec(`
  CREATE TABLE IF NOT EXISTS shop_accounts (
    id TEXT PRIMARY KEY,
    shop_name TEXT NOT NULL,
    slug TEXT NOT NULL UNIQUE,
    contact_name TEXT NOT NULL,
    contact_email TEXT NOT NULL UNIQUE,
    stripe_account_id TEXT,
    ship_name TEXT,
    ship_street1 TEXT,
    ship_city TEXT,
    ship_state TEXT,
    ship_zip TEXT,
    ship_phone TEXT,
    status TEXT DEFAULT 'active',
    created_at TEXT DEFAULT (datetime('now'))
  );
`);

// CCX tables (full create — safe with IF NOT EXISTS)
db.exec(`
  CREATE TABLE IF NOT EXISTS ccx_teams (
    id TEXT PRIMARY KEY,
    team_name TEXT NOT NULL,
    school TEXT NOT NULL,
    code TEXT NOT NULL UNIQUE,
    captain_name TEXT NOT NULL,
    captain_email TEXT NOT NULL UNIQUE,
    payout_email TEXT,
    fund_balance INTEGER DEFAULT 0,
    total_earned INTEGER DEFAULT 0,
    status TEXT DEFAULT 'active',
    auth_token TEXT,
    token_expires TEXT,
    created_at TEXT DEFAULT (datetime('now'))
  );
  CREATE TABLE IF NOT EXISTS ccx_payouts (
    id TEXT PRIMARY KEY,
    team_id TEXT NOT NULL,
    amount INTEGER NOT NULL,
    status TEXT DEFAULT 'pending',
    created_at TEXT DEFAULT (datetime('now')),
    paid_at TEXT
  );
`);

// ── COMMUNITIES SCHEMA ───────────────────────────────────────────────────────
db.exec(`
  CREATE TABLE IF NOT EXISTS communities (
    id TEXT PRIMARY KEY,
    slug TEXT NOT NULL UNIQUE,
    name TEXT NOT NULL,
    tagline TEXT DEFAULT '',
    logo_url TEXT DEFAULT '',
    accent_color TEXT DEFAULT '#E85D26',
    cause_pct INTEGER DEFAULT 0,
    cause_label TEXT DEFAULT '',
    admin_email TEXT NOT NULL,
    status TEXT DEFAULT 'active',
    created_at TEXT DEFAULT (datetime('now'))
  );
  CREATE TABLE IF NOT EXISTS community_members (
    id TEXT PRIMARY KEY,
    community_id TEXT NOT NULL,
    email TEXT NOT NULL,
    status TEXT DEFAULT 'approved',
    joined_at TEXT DEFAULT (datetime('now')),
    UNIQUE(community_id, email)
  );
  CREATE TABLE IF NOT EXISTS listing_action_tokens (
    id TEXT PRIMARY KEY,
    listing_id TEXT NOT NULL,
    seller_email TEXT NOT NULL,
    action TEXT NOT NULL,
    token TEXT NOT NULL UNIQUE,
    expires_at TEXT NOT NULL,
    used INTEGER DEFAULT 0,
    created_at TEXT DEFAULT (datetime('now'))
  );
`);

// ── SELLER WALLET SCHEMA ─────────────────────────────────────────────────────
db.exec(`
  CREATE TABLE IF NOT EXISTS seller_wallet_events (
    id TEXT PRIMARY KEY,
    seller_email TEXT NOT NULL,
    sale_id TEXT,
    amount INTEGER NOT NULL,
    type TEXT NOT NULL,
    description TEXT,
    created_at TEXT DEFAULT (datetime('now'))
  );
  CREATE TABLE IF NOT EXISTS seller_payout_requests (
    id TEXT PRIMARY KEY,
    seller_email TEXT NOT NULL,
    amount INTEGER NOT NULL,
    status TEXT DEFAULT 'pending',
    notes TEXT,
    created_at TEXT DEFAULT (datetime('now')),
    processed_at TEXT
  );
  CREATE TABLE IF NOT EXISTS brand_pages (
    id TEXT PRIMARY KEY,
    slug TEXT NOT NULL UNIQUE,
    name TEXT NOT NULL,
    tagline TEXT DEFAULT '',
    logo_url TEXT DEFAULT '',
    accent_color TEXT DEFAULT '#C8613F',
    created_at TEXT DEFAULT (datetime('now'))
  );
  CREATE TABLE IF NOT EXISTS rep_pages (
    id TEXT PRIMARY KEY,
    slug TEXT NOT NULL UNIQUE,
    seller_email TEXT NOT NULL UNIQUE,
    name TEXT NOT NULL,
    bio TEXT DEFAULT '',
    logo_url TEXT DEFAULT '',
    brands TEXT DEFAULT '[]',
    created_at TEXT DEFAULT (datetime('now'))
  );
`);

// Ensure listing_action_tokens table exists (belt-and-suspenders for existing DBs)
db.exec(`
  CREATE TABLE IF NOT EXISTS listing_action_tokens (
    id TEXT PRIMARY KEY,
    listing_id TEXT NOT NULL,
    seller_email TEXT NOT NULL,
    action TEXT NOT NULL,
    token TEXT NOT NULL UNIQUE,
    expires_at TEXT NOT NULL,
    used INTEGER DEFAULT 0,
    created_at TEXT DEFAULT (datetime('now'))
  );
`);

// Migrations for existing DBs
[
  `ALTER TABLE listings ADD COLUMN community_id TEXT DEFAULT NULL`,
  `ALTER TABLE communities ADD COLUMN featured_listing_ids TEXT DEFAULT '[]'`,
  `ALTER TABLE listings ADD COLUMN delivery_type TEXT DEFAULT 'ship'`,
  `ALTER TABLE listings ADD COLUMN allows_pickup INTEGER DEFAULT 0`,
  // Stripe Connect on pro consign athletes
  `ALTER TABLE pro_consign_athletes ADD COLUMN stripe_account_id TEXT DEFAULT NULL`,
  `ALTER TABLE pro_consign_athletes ADD COLUMN stripe_status TEXT DEFAULT 'no_stripe'`,
  `ALTER TABLE pro_consign_athletes ADD COLUMN logo_url TEXT DEFAULT NULL`,
  // Stripe Connect on CCX teams
  `ALTER TABLE ccx_teams ADD COLUMN stripe_account_id TEXT DEFAULT NULL`,
  `ALTER TABLE ccx_teams ADD COLUMN stripe_status TEXT DEFAULT 'no_stripe'`,
  `ALTER TABLE ccx_teams ADD COLUMN logo_url TEXT DEFAULT NULL`,
  // Logo on shop_accounts (covers shops + pro athlete shops)
  `ALTER TABLE shop_accounts ADD COLUMN logo_url TEXT DEFAULT NULL`,
  // shop_accounts wallet columns (added in consign update — safe no-ops if already exist)
  `ALTER TABLE shop_accounts ADD COLUMN shop_type TEXT DEFAULT 'shop'`,
  `ALTER TABLE shop_accounts ADD COLUMN consign_mode INTEGER DEFAULT 0`,
  `ALTER TABLE shop_accounts ADD COLUMN venmo TEXT DEFAULT NULL`,
  `ALTER TABLE shop_accounts ADD COLUMN paypal TEXT DEFAULT NULL`,
  `ALTER TABLE shop_accounts ADD COLUMN bank_routing TEXT DEFAULT NULL`,
  `ALTER TABLE shop_accounts ADD COLUMN bank_account TEXT DEFAULT NULL`,
  `ALTER TABLE shop_accounts ADD COLUMN wallet_balance INTEGER DEFAULT 0`,
  `ALTER TABLE shop_accounts ADD COLUMN total_earned INTEGER DEFAULT 0`,
  // Stripe status on shop_accounts
  `ALTER TABLE shop_accounts ADD COLUMN stripe_status TEXT DEFAULT 'no_stripe'`,
  // Seller wallet
  `ALTER TABLE seller_sessions ADD COLUMN wallet_balance INTEGER DEFAULT 0`,
  `ALTER TABLE seller_sessions ADD COLUMN wallet_total_earned INTEGER DEFAULT 0`,
  // Brand tagging on listings
  `ALTER TABLE listings ADD COLUMN brand TEXT DEFAULT NULL`,
  // Rep/seller profile pages
  `ALTER TABLE seller_sessions ADD COLUMN rep_slug TEXT DEFAULT NULL`,
  `ALTER TABLE seller_sessions ADD COLUMN rep_bio TEXT DEFAULT NULL`,
  // Founding seller tier
  `ALTER TABLE seller_sessions ADD COLUMN seller_tier TEXT DEFAULT 'standard'`,
  `ALTER TABLE shop_accounts ADD COLUMN seller_tier TEXT DEFAULT 'standard'`,
  // Founding seller donation fields
  `ALTER TABLE seller_sessions ADD COLUMN donation_recipient TEXT DEFAULT NULL`,
  `ALTER TABLE seller_sessions ADD COLUMN donation_recipient_url TEXT DEFAULT NULL`,
  `ALTER TABLE seller_sessions ADD COLUMN extra_donation_pct INTEGER DEFAULT 0`,
  `ALTER TABLE sales ADD COLUMN seller_donation INTEGER DEFAULT 0`,
  `ALTER TABLE sales ADD COLUMN donation_recipient TEXT DEFAULT NULL`,
].forEach(sql => { try { db.exec(sql); } catch(e) {} });

// Founding seller audit log
db.exec(`CREATE TABLE IF NOT EXISTS founding_seller_log (
  id TEXT PRIMARY KEY,
  action TEXT NOT NULL,
  email TEXT NOT NULL,
  account_type TEXT NOT NULL,
  admin_ip TEXT,
  created_at TEXT DEFAULT (datetime('now'))
)`);
function logFoundingAction(action, email, accountType, ip) {
  try { db.prepare("INSERT INTO founding_seller_log (id,action,email,account_type,admin_ip) VALUES (?,?,?,?,?)").run(require('crypto').randomUUID(), action, email, accountType, ip || null); } catch(e) {}
}

// One-time: auto-tag brands on existing listings that have no brand set
try {
  const untagged = db.prepare("SELECT id, title, keywords FROM listings WHERE brand IS NULL AND status='approved'").all();
  let tagged = 0;
  for (const l of untagged) {
    const brand = detectBrand(l.title, l.keywords);
    if (brand) { db.prepare("UPDATE listings SET brand=? WHERE id=?").run(brand, l.id); tagged++; }
  }
  if (tagged > 0) console.log(`[migration] Auto-tagged ${tagged} listings with brands`);
} catch(e) { console.error('[migration] brand auto-tag failed:', e.message); }

// DBP stripe_account_id migration removed — was incorrectly clearing all Stripe IDs on every deploy

// ── TRUST LAYER ──────────────────────────────────────────────────────────────
// Provenance fields, Indian Arts and Crafts Act attestation, prohibited-item screen,
// and a human review step. Listings start as 'pending_review' and go live only on approval.
[
  `ALTER TABLE listings ADD COLUMN maker_name TEXT`,
  `ALTER TABLE listings ADD COLUMN tribe_affiliation TEXT`,
  `ALTER TABLE listings ADD COLUMN maker_status TEXT DEFAULT 'unverified'`,
  `ALTER TABLE listings ADD COLUMN year_made TEXT`,
  `ALTER TABLE listings ADD COLUMN provenance TEXT`,
  `ALTER TABLE listings ADD COLUMN materials TEXT`,
  `ALTER TABLE listings ADD COLUMN dimensions TEXT`,
  `ALTER TABLE listings ADD COLUMN iaca_attested INTEGER DEFAULT 0`,
  `ALTER TABLE listings ADD COLUMN iaca_attested_at TEXT`,
  `ALTER TABLE listings ADD COLUMN review_notes TEXT`,
  `ALTER TABLE listings ADD COLUMN reviewed_at TEXT`,
  `ALTER TABLE listings ADD COLUMN record TEXT`,
].forEach(sql => { try { db.exec(sql); } catch (e) { /* column already exists */ } });

// ── HEIRLOOM RECORD ──────────────────────────────────────────────────────────
// Structured, seller-stated documentation shown publicly on every listing.
// Always labeled seller-stated; maker_status='verified' (set by a reviewer) adds a verified mark.
const REC_BASIS = {
  signed: 'Signed or hallmarked by the maker',
  paperwork: 'Paperwork names the maker',
  bought_from_maker: 'Bought directly from the maker',
  dealer: 'Dealer or gallery attribution',
  family: 'Family history only',
  unknown: 'Maker unknown'
};
const REC_PAPER = { none: 'None', receipt: 'Receipt or invoice', appraisal: 'Appraisal', tag_catalog: 'Gallery tag or catalog', certificate: 'Certificate or letter', multiple: 'More than one document' };
function buildRecord(b) {
  const clip = (v, n) => String(v == null ? '' : v).trim().slice(0, n);
  return {
    basis: REC_BASIS[b.rec_basis] ? b.rec_basis : '',
    signature: clip(b.rec_signature, 120),
    method: clip(b.rec_method, 120),
    paperwork: REC_PAPER[b.rec_paperwork] ? b.rec_paperwork : '',
    repairs: ['none', 'yes'].includes(b.rec_repairs) ? b.rec_repairs : '',
    repair_note: clip(b.rec_repair_note, 200)
  };
}
function recordRows(l) {
  let r = {}; try { r = JSON.parse(l.record || '{}') || {}; } catch (e) {}
  const rows = [];
  const add = (k, v) => { if (v) rows.push([k, v]); };
  add('Maker', l.maker_name);
  add('Tribe or pueblo', l.tribe_affiliation);
  add('Region', l.region);
  add('How the maker is known', REC_BASIS[r.basis]);
  add('Signature or mark', r.signature);
  add('Year made', l.year_made);
  add('How it was made', r.method);
  add('Materials', l.materials);
  add('Dimensions', l.dimensions);
  add('Condition', l.condition);
  add('Repairs or restoration', r.repairs === 'none' ? 'None that the seller knows of' : (r.repairs === 'yes' ? (r.repair_note || 'Yes') : ''));
  add('Paperwork', REC_PAPER[r.paperwork]);
  add('Provenance', l.provenance);
  return rows;
}
function recordHtml(l) {
  const rows = recordRows(l);
  if (!rows.length) return '';
  const verified = l.maker_status === 'verified';
  return `<div class="section-label" style="margin-top:28px">Heirloom Record</div>
    <div style="border:1px solid rgba(255,255,255,.12);padding:4px 16px;margin-bottom:8px">${rows.map(([k, v]) => `<div style="display:flex;gap:14px;padding:11px 0;border-bottom:1px solid rgba(255,255,255,.08);font-size:14px;line-height:1.6;font-family:system-ui,sans-serif"><b style="flex:0 0 38%;font-weight:600;color:#CDB68B">${escH(k)}</b><span style="color:#ddd;min-width:0;overflow-wrap:anywhere">${escH(v)}</span></div>`).join('')}</div>
    <div style="font-size:12px;color:#8f8878;line-height:1.6;font-family:system-ui,sans-serif">${verified ? 'Maker details reviewed by Heirloom against the documentation provided. ' : 'Seller-stated. '}Heirloom does not certify authenticity. <a href="${SITE_URL}/blog/buying-native-american-art-legally" style="color:#CDB68B">How the law protects buyers</a>.</div>`;
}

// Items that cannot be listed. Matched against the seller's own text.
const PROHIBITED_PATTERNS = [
  { re: /\b(eagle|hawk|owl|falcon)\b[^.]{0,30}\bfeathers?\b|\bfeathers?\b[^.]{0,30}\b(eagle|hawk|owl|falcon)\b/i, why: 'Eagle and other protected migratory bird feathers cannot be sold.' },
  { re: /\bhuman (remains|bones?|skull|hair)\b|\bburial\b|\bgrave ?goods?\b|\bfunerary\b|\bskeleton\b/i, why: 'Human remains and burial or funerary items cannot be listed.' },
  { re: /\b(sacred|medicine) bundle\b|\bceremonial (mask|regalia|object)s?\b|\bsacred (object|item)s?\b/i, why: 'Sacred and ceremonial objects are not accepted.' },
];
function screenProhibited(...fields) {
  const text = fields.filter(Boolean).join(' \n ');
  for (const p of PROHIBITED_PATTERNS) if (p.re.test(text)) return p.why;
  return null;
}
// Claims we cannot verify from a seller's say-so alone; flagged for the reviewer.
function flagClaims(...fields) {
  const text = fields.filter(Boolean).join(' ');
  const hits = text.match(/\b(authentic|genuine|certified|guaranteed|handmade by|museum[- ]quality)\b/ig);
  return hits ? [...new Set(hits.map(h => h.toLowerCase()))] : [];
}

// ── SHIPPING LABEL TIERS ─────────────────────────────────────────────────────
// Flat-rate tiers (cents). These are what we CHARGE buyers.
// Actual EasyPost label cost will be less — margin is platform revenue.
const LABEL_TIERS = {
  xs: { label: '0–1 lb',   maxOz: 16,   price: 600  }, // $6
  sm: { label: '1–5 lb',   maxOz: 80,   price: 1000 }, // $10
  md: { label: '5–20 lb',  maxOz: 320,  price: 1600 }, // $16
  lg: { label: '20+ lb',   maxOz: 99999,price: 4500 }, // $45
};

function getLabelTier(weightOz) {
  if (!weightOz || weightOz <= 16)  return { tier: 'xs', ...LABEL_TIERS.xs };
  if (weightOz <= 80)               return { tier: 'sm', ...LABEL_TIERS.sm };
  if (weightOz <= 320)              return { tier: 'md', ...LABEL_TIERS.md };
  return                                   { tier: 'lg', ...LABEL_TIERS.lg };
}

// ── INSURED SHIPPING ─────────────────────────────────────────────────────────
// Every shipped sale is insured for the sale price through Shippo's built-in coverage.
// The buyer pays the insurance at cost as part of the "Insured shipping" line at checkout.
// Rate: Shippo lists 1.25% of insured value for domestic shipments. Override with INSURANCE_RATE_PCT.
const INSURANCE_RATE_BPS       = Math.round(parseFloat(process.env.INSURANCE_RATE_PCT || '1.25') * 100); // 125 = 1.25%
const INSURANCE_MAX_CENTS      = 1000000; // coverage limit per shipment: $10,000
const SIGNATURE_THRESHOLD      = 50000;   // signature on delivery at $500 and up
const JEWELRY_SIG_THRESHOLD    = 25000;   // the insurer requires a signature on jewelry at $250 and up
const JEWELRY_CATS = new Set(['Bracelets & Cuffs','Rings','Necklaces','Earrings','Zuni Inlay & Needlepoint','Heishi & Beadwork Jewelry','Concho Belts & Buckles']);
const SOFT_CATS    = new Set(['Navajo Rugs','Navajo Weavings','Blankets & Textiles','Beadwork']);

function insuredValueFor(priceCents) { return Math.min(Math.max(priceCents || 0, 0), INSURANCE_MAX_CENTS); }
function insuranceFeeFor(priceCents) { return Math.ceil(insuredValueFor(priceCents) * INSURANCE_RATE_BPS / 10000); }
function needsSignature(priceCents, category) {
  if (priceCents >= SIGNATURE_THRESHOLD) return true;
  return JEWELRY_CATS.has(category) && priceCents >= JEWELRY_SIG_THRESHOLD;
}
// Anything that is not jewelry or a textile is packed as fragile (pottery, carvings, baskets, framed work).
function isFragileCategory(category) { return !JEWELRY_CATS.has(category) && !SOFT_CATS.has(category); }

// Packing rules sellers must follow. These mirror the insurer's packaging conditions,
// so a claim is not refused for how the box was packed.
function packingRequirements(category) {
  const fragile = isFragileCategory(category);
  const jewelry = JEWELRY_CATS.has(category);
  const items = [];
  if (fragile) items.push('Box inside a box: wrap the piece, pack it in an inner box, then float that box in a larger one with 6 inches of cushioning on every side.');
  items.push('At least 2 inches of foam or air-pillow cushioning between the piece and every wall of its box. Paper, newspaper, clothing and loose cardboard do not count.');
  items.push('More than one piece: wrap each one separately and keep 2 inches of cushioning between them.');
  items.push('Over 10 lb packed: use a double-wall box with foam on all corners.');
  items.push('Plain box with no logos and nothing on the outside that describes what is inside.');
  items.push('Seal every top and bottom seam with 2-inch plastic packing tape in an H pattern. No duct tape, masking tape or string.');
  return {
    fragile, jewelry, items,
    photos: [
      'The piece in its box before you close it, with the cushioning visible on all sides.',
      'The sealed outer box, showing the taped seams.'
    ]
  };
}
function packingListHtml(category) {
  const p = packingRequirements(category);
  return `<ul style="font-size:13px;color:#333;line-height:1.6;margin:8px 0 0;padding-left:18px;">${p.items.map(i => `<li style="margin-bottom:4px;">${i}</li>`).join('')}</ul>`;
}
// What the buyer is charged on top of the item for a shipped sale.
function shippingProtection(priceCents, category) {
  return {
    insurance:          insuranceFeeFor(priceCents),
    insured_value:      insuredValueFor(priceCents),
    signature_required: needsSignature(priceCents, category)
  };
}

// Buys the insured label for a paid sale and emails it. Used once the seller has uploaded
// packed-box photos, and by the admin retry endpoint.
async function generateLabelForSale(sale, listing, opts = {}) {
  const sellerAddr = db.prepare("SELECT ship_name, ship_street1, ship_city, ship_state, ship_zip, ship_phone FROM seller_sessions WHERE email=? AND used=1 AND ship_street1 IS NOT NULL ORDER BY created_at DESC LIMIT 1").get(listing.seller_email);
  if (!sellerAddr) throw new Error('Seller has no shipping address saved');
  if (!sale.buyer_street1) throw new Error('Sale has no buyer address');

  const insuredValue = sale.insured_value > 0 ? sale.insured_value : insuredValueFor(sale.amount);
  const signature    = !!sale.signature_required || needsSignature(sale.amount, listing.category);
  let dims = null;
  try { dims = sale.packed_dims ? JSON.parse(sale.packed_dims) : null; } catch (e) { dims = null; }

  const label = await createShippingLabel({
    fromAddress: { name: sellerAddr.ship_name, street1: sellerAddr.ship_street1, city: sellerAddr.ship_city, state: sellerAddr.ship_state, zip: sellerAddr.ship_zip, phone: sellerAddr.ship_phone || '', email: listing.seller_email, country: 'US' },
    toAddress:   { name: sale.buyer_name || sale.buyer_email, street1: sale.buyer_street1, city: sale.buyer_city, state: sale.buyer_state, zip: sale.buyer_zip, country: 'US' },
    weightOz:    sale.packed_weight_oz || listing.weight_oz || 16,
    parcel:      dims,
    listingTitle: listing.title,
    contentDesc: listing.category || 'Art object',
    insuredValueCents: insuredValue,
    signature,
    allowUninsured: !!opts.allowUninsured
  });

  // The 7-day fallback payout clock starts when the label is created, not at purchase,
  // so time the seller spends packing never eats into the buyer's window.
  const payoutAfter = new Date(Date.now() + 7 * 24 * 60 * 60 * 1000).toISOString();
  db.prepare("UPDATE sales SET label_url=?, tracking_number=?, tracking_url=?, shippo_tracker_id=?, insured_value=?, signature_required=?, insurance_cost_actual=?, label_generated_at=datetime('now'), payout_after=? WHERE id=?")
    .run(label.labelUrl, label.trackingNumber, label.trackingUrl, label.trackerObjectId || null, label.insured ? insuredValue : 0, signature ? 1 : 0, Math.round(label.insuranceCost * 100), payoutAfter, sale.id);
  console.log(`Label generated: ${label.trackingNumber} (${label.carrier} ${label.service} $${label.rate}, insured $${(insuredValue/100).toFixed(2)} for $${label.insuranceCost}, signature ${signature ? 'yes' : 'no'})`);

  const insuredFmt = `$${(insuredValue / 100).toFixed(2)}`;
  await sendEmail(listing.seller_email, `Your insured label: ${listing.title}`, emailTemplate('Your Label Is Ready',
    `<p style="font-size:15px;color:#1A1A14;margin:0 0 16px;">Thanks for the packing photos. Here is your prepaid label for <strong>${listing.title}</strong>.</p>
     <div style="background:#E8E0D0;padding:16px 20px;margin-bottom:20px;">
       <a href="${label.labelUrl}" style="display:inline-block;background:#1A1A14;color:#C8613F;padding:10px 20px;font-size:13px;font-weight:600;text-decoration:none;">Download Label →</a>
       <p style="font-size:12px;color:#555;margin:10px 0 0;">Tracking: ${label.trackingNumber}<br>${label.insured ? `Insured for ${insuredFmt}.` : 'Insurance not attached. We will be in touch before you ship.'}${signature ? ' Signature required on delivery.' : ''}</p>
     </div>
     <p style="font-size:13px;color:#555;margin:0;">Hand the box to the carrier and get an acceptance scan. Do not leave it in an unattended drop box.</p>`
  )).catch(e => console.warn('[label] seller email failed:', e.message));

  await sendEmail(sale.buyer_email, `Your ${listing.title} is on its way`, emailTemplate('Order Shipped',
    `<p style="font-size:15px;color:#1A1A14;margin:0 0 16px;">Your <strong>${listing.title}</strong> has been packed and a label has been created.</p>
     <div style="background:#E8E0D0;padding:16px 20px;margin-bottom:20px;">
       <p style="font-size:13px;color:#888;margin:0 0 4px;">Tracking number</p>
       <p style="font-size:18px;font-weight:700;color:#1A1A14;margin:0 0 10px;">${label.trackingNumber}</p>
       ${label.trackingUrl ? `<a href="${label.trackingUrl}" style="display:inline-block;background:#C8613F;color:white;padding:10px 20px;font-size:13px;font-weight:600;text-decoration:none;">Track Package →</a>` : ''}
       <p style="font-size:12px;color:#555;margin:10px 0 0;">${label.insured ? `Insured for ${insuredFmt}.` : ''}${signature ? ' Someone will need to sign for it on delivery.' : ''}</p>
     </div>
     <p style="font-size:13px;color:#555;margin:0;"><strong>When it arrives:</strong> photograph the box before you open it, then open it right away. If anything is damaged, keep the box and all the packing material and report it within 72 hours of delivery.</p>`
  )).catch(e => console.warn('[label] buyer email failed:', e.message));

  return label;
}

// ── BRAND AUTO-DETECTION ─────────────────────────────────────────────────────
// Cycling-era brand list removed: names like "Smith", "Bell" or "Craft" would mislabel art listings.
const KNOWN_BRANDS = [];

function detectBrand(title, keywords) {
  const text = `${title} ${keywords || ''}`.toLowerCase();
  for (const brand of KNOWN_BRANDS) {
    if (text.includes(brand.toLowerCase())) return brand;
  }
  return null;
}

// ── FEE STRUCTURE ────────────────────────────────────────────────────────────
// Three-tier model:
//   Individual sellers:  85% seller / 15% Heirloom (13% platform + 2% CCX if applicable)
//   Founding sellers:    90% seller / 10% Heirloom (locked in for life, first 50 accounts)
//   Shop / pro athlete:  65% seller / 35% Heirloom
//   Pro consign (drop-off): 75% athlete / 25% Heirloom (Heirloom posts, athlete drops off)
// Shipping passes through at cost (flat tier price charged to buyer).
// Stripe fee (~2.9% + $0.30) comes out of Heirloom's platform share.
const FOUNDING_SELLER_CAP = 50;
function getFoundingSellerCount() {
  const r1 = db.prepare("SELECT COUNT(*) as n FROM seller_sessions WHERE seller_tier='founding'").get();
  const r2 = db.prepare("SELECT COUNT(*) as n FROM shop_accounts WHERE seller_tier='founding'").get();
  return (r1?.n || 0) + (r2?.n || 0);
}
// Shops with 20+ approved, unsold listings get 90/10; below 20 they pay the standard 85/15.
// Evaluated live, so a shop that drops under 20 returns to 85/15.
const SHOP_VOLUME_MIN = 20;
function effectiveSellerTier(email, accountType, tier) {
  tier = tier || 'standard';
  if (accountType !== 'shop' || tier === 'founding') return tier;
  try {
    const n = db.prepare("SELECT COUNT(*) AS n FROM listings WHERE seller_email=? AND status='approved' AND sold_at IS NULL").get(email).n;
    return n >= SHOP_VOLUME_MIN ? 'volume' : tier;
  } catch (e) { return tier; }
}
function calculateSplit(itemPriceCents, shippingCents, ccxCode, accountType, sellerTier) {
  shippingCents = shippingCents || 0;
  const isShop        = accountType === 'shop';
  const isProConsign  = accountType === 'pro_consign';
  const isFounding    = sellerTier === 'founding' || sellerTier === 'volume'; // volume = shop with 20+ active listings
  // pro_athlete: athlete lists own gear, same 85/15 as individual sellers
  // founding sellers: 90/10 regardless of account type (individual or shop)
  // Heirloom: shops pay the same flat 15% as individual sellers (85/15)
  const sellerPct     = isFounding ? 90 : (isProConsign ? 75 : 85);
  const platformPct   = isFounding ? 10 : (isProConsign ? 25 : 15);
  const totalCents    = itemPriceCents + shippingCents;
  const stripeFee     = Math.round(totalCents * 0.029 + 30);
  const platformFee   = Math.round(itemPriceCents * (platformPct / 100));
  const ccxFund       = (!isShop && !isProConsign && ccxCode) ? Math.round(itemPriceCents * 0.02) : 0; // 2% CCX, individual only
  const goodkitNet    = platformFee - ccxFund;
  const sellerNet     = itemPriceCents - platformFee + shippingCents;
  const platformNet   = Math.max(goodkitNet - stripeFee, 0);
  return {
    itemPrice:    itemPriceCents / 100,
    shipping:     shippingCents  / 100,
    total:        totalCents     / 100,
    sellerNet:    sellerNet      / 100,
    platformFee:  platformFee    / 100,
    ccxFund:      ccxFund        / 100,
    platformNet:  platformNet    / 100,
    stripeFee:    stripeFee      / 100,
    sellerPct,
    platformPct,
    accountType:  accountType || 'individual',
    ccxCode:      ccxCode || null
  };
}

// ── MIDDLEWARE ───────────────────────────────────────────────────────────────
app.use(cors({
  origin: [
    'https://goodkit.com', 'https://www.goodkit.com',
    'https://heirloomtrades.com', 'https://www.heirloomtrades.com',
    'http://localhost:3000'
  ],
  credentials: true
}));
app.use('/webhook', express.raw({ type: 'application/json' }));
app.use(express.json());
// Retired cycling-era features (CCX teams, communities): routes and pages disabled.
app.use((req, res, next) => {
  if (/^\/(ccx|community|communities|admin\/ccx|admin\/communities|api\/communities)(\/|$)/i.test(req.path) ||
      /goodkit-(ccx|community)/i.test(req.path)) {
    return res.status(404).send('Not found');
  }
  next();
});

// Tell crawlers not to index API responses
app.use((req, res, next) => {
  const host = req.headers.host || '';
  if (host.startsWith('api.')) {
    res.setHeader('X-Robots-Tag', 'noindex, nofollow');
  }
  next();
});

// ── Rate limiting ─────────────────────────────────────────────────────────────
// Behind Railway's proxy: without this every visitor shares the proxy's IP and one rate-limit counter.
app.set('trust proxy', 1);
const apiLimiter = rateLimit({
  windowMs: 15 * 60 * 1000, // 15 minutes
  max: 300,
  standardHeaders: true,
  legacyHeaders: false,
  skip: (req) => req.originalUrl.startsWith('/api/collector/'), // signed-in collection work has its own limits
  message: { error: 'Too many requests, please try again later.' }
});

const checkoutLimiter = rateLimit({
  windowMs: 60 * 60 * 1000, // 1 hour
  max: 20,
  standardHeaders: true,
  legacyHeaders: false,
  message: { error: 'Too many checkout attempts, please try again later.' }
});

const uploadLimiter = rateLimit({
  windowMs: 60 * 60 * 1000, // 1 hour
  max: 50,
  standardHeaders: true,
  legacyHeaders: false,
  message: { error: 'Upload limit reached, please try again later.' }
});

app.use('/api/', apiLimiter);
app.use('/api/checkout', checkoutLimiter);
app.use('/api/listings', (req, res, next) => {
  if (req.method === 'POST') return uploadLimiter(req, res, next);
  next();
});

const uploadDir = process.env.UPLOAD_DIR || './uploads';
if (!fs.existsSync(uploadDir)) fs.mkdirSync(uploadDir, { recursive: true });
const upload = multer({
  storage: multer.diskStorage({
    destination: uploadDir,
    filename: (req, file, cb) => cb(null, uuidv4() + path.extname(file.originalname))
  }),
  limits: { fileSize: 10 * 1024 * 1024 },
  fileFilter: (req, file, cb) => {
    if (file.mimetype.startsWith('image/')) cb(null, true);
    else cb(new Error('Images only'));
  }
});
app.use('/uploads', express.static(uploadDir));
app.use(express.static(__dirname, { index: false })); // serve icons, og-image, html files

// ── EMAIL ────────────────────────────────────────────────────────────────────
async function sendEmail(to, subject, html) {
  try {
    const r = await resend.emails.send({ from: FROM_EMAIL, to, subject, html });
    if (r && r.error) { console.error('EMAIL FAILED (Resend):', r.error.message || JSON.stringify(r.error), '| from:', FROM_EMAIL, '| to:', to); return false; }
    return true;
  } catch(err) { console.error('Email error:', err.message, '| from:', FROM_EMAIL); return false; }
}

// Heirloom brand: Trail Burn #C8613F, Paper #F5F0E8, Gravel ink #1A1A14
function emailTemplate(title, body) {
  return `<div style="font-family:Arial,sans-serif;max-width:560px;margin:0 auto;background:#F5F0E8;">
    <div style="background:#1A1A14;padding:28px 32px;">
      <p style="font-size:11px;letter-spacing:0.25em;text-transform:uppercase;color:#666;margin:0 0 6px;">Heirloom</p>
      <h1 style="font-size:22px;color:#F5F0E8;margin:0;font-weight:400;">${title}</h1>
    </div>
    <div style="padding:28px 32px;">${body}</div>
    <div style="background:#E8E0D0;padding:16px 32px;">
      <p style="font-size:11px;color:#888;margin:0;">
        heirloomtrades.com · <a href="${BASE_URL}" style="color:#C8613F;">it's supposed to be fun.</a>
      </p>
    </div>
  </div>`;
}

// ── PARTNER WELCOME EMAIL ─────────────────────────────────────────────────────
// Sent to shops, pro athletes, pro consign athletes, and CCX teams on creation.
// entityType: 'shop' | 'pro_athlete' | 'consign_athlete' | 'ccx_team'
async function sendPartnerWelcome({ to, recipientName, entityName, entityType, loginLink, artworkUploadUrl }) {
  const typeLabels = {
    shop:             { label: 'Shop Partner', fee: '85% of each sale (90% once you have 20 or more pieces listed)' },
    pro_athlete:      { label: 'Verified Pro Athlete Shop', fee: '85% of each sale' },
    consign_athlete:  { label: 'Pro Consignment Partner', fee: '75% of each sale' },
    ccx_team:         { label: 'CCX Team Partner', fee: '85% seller keeps · 2% to your team fund · 13% Heirloom' },
  };
  const { label, fee } = typeLabels[entityType] || { label: 'Partner', fee: '' };

  await sendEmail(to, `Welcome to Heirloom — ${entityName}`, emailTemplate(`Welcome to the team, ${recipientName}! ◉`, `
    <p style="font-size:15px;color:#1A1A14;line-height:1.8;margin:0 0 20px;">
      You're now a <strong>${label}</strong> on <strong>Heirloom</strong> — a marketplace for Native American art resale.
    </p>

    <div style="background:#E8E0D0;padding:18px 22px;margin-bottom:20px;border-left:4px solid #C8613F;">
      <p style="font-size:11px;letter-spacing:0.15em;text-transform:uppercase;color:#888;margin:0 0 4px;">Your payout</p>
      <p style="font-size:16px;font-weight:700;color:#1A1A14;margin:0;">${fee}</p>
    </div>

    <p style="font-size:14px;color:#555;line-height:1.8;margin:0 0 16px;">
      <strong>What Heirloom is:</strong> A marketplace for pre-owned Native American art — pottery, weavings, jewelry, baskets and more. We review listings, handle payments securely, provide insured shipping labels, and show maker and provenance details as seller-stated. We do not certify authenticity.
    </p>

    <p style="font-size:14px;color:#555;line-height:1.8;margin:0 0 16px;">
      <strong>Our giving:</strong> 10% of Heirloom's fee goes to the Native Arts and Cultures Foundation, a Native-led nonprofit supporting Native artists. It comes out of our cut, never yours.
    </p>

    ${loginLink ? `
    <p style="font-size:14px;color:#555;margin:0 0 8px;"><strong>Your seller dashboard:</strong></p>
    <a href="${loginLink}" style="display:inline-block;background:#C8613F;color:white;padding:12px 24px;font-size:14px;font-weight:600;text-decoration:none;margin-bottom:24px;">Access Your Dashboard →</a>
    ` : ''}

    <div style="background:#FFF8F5;border:2px dashed #C8613F;padding:18px 22px;margin-bottom:20px;">
      <p style="font-size:13px;font-weight:700;color:#C8613F;margin:0 0 8px;">📸 One thing we need from you</p>
      <p style="font-size:13px;color:#555;line-height:1.7;margin:0 0 12px;">
        Send us your <strong>logo or badge artwork</strong> — a PNG or SVG works great. We'll display it on your profile page and badge so buyers know exactly who they're buying from. This builds real trust with your community.
      </p>
      <p style="font-size:13px;color:#555;margin:0;">
        Just reply to this email with your artwork attached, or send it to <a href="mailto:${SUPPORT_EMAIL}" style="color:#C8613F;">${SUPPORT_EMAIL}</a> with your shop name in the subject line.
      </p>
    </div>

    <p style="font-size:13px;color:#888;line-height:1.7;margin:0;">
      Questions? Reply here anytime. We're a small team and we read every message.<br>
      — Casey &amp; Sam, Heirloom
    </p>
  `));
}

// ── LISTING ALERTS ───────────────────────────────────────────────────────────
async function fireListingAlerts(listing) {
  try {
    const alerts = db.prepare("SELECT * FROM listing_alerts WHERE active = 1").all();
    for (const alert of alerts) {
      const priceMatch    = !alert.max_price || listing.price <= alert.max_price;
      const categoryMatch = !alert.category  || alert.category === listing.category;
      const conditionMatch = !alert.condition || alert.condition === listing.condition;
      // Free-text "looking for" match: every word must appear in the title, category, description or keywords
      let keywordMatch = true;
      if (alert.keywords) {
        const hay = [listing.title, listing.category, listing.description, listing.keywords].filter(Boolean).join(' ').toLowerCase();
        keywordMatch = String(alert.keywords).toLowerCase().split(/[^a-z0-9]+/).filter(w => w.length > 1).every(w => hay.includes(w));
      }
      if (!priceMatch || !categoryMatch || !conditionMatch || !keywordMatch) continue;
      const unsubUrl = `${BASE_URL}/alerts/unsubscribe?token=${alert.unsubscribe_token}`;
      const listingUrl = `${BASE_URL}/listing/${listing.id}-${slugify(listing.title)}`;
      await sendEmail(alert.email, `Now available: ${listing.title}`, emailTemplate('A piece you wanted is here',
        `<p style="font-size:15px;color:#1A1A14;line-height:1.7;margin:0 0 16px;">${alert.keywords ? `You asked us to watch for <strong>${escH(alert.keywords)}</strong>. ` : ''}A matching piece was just listed on Heirloom Trades.</p>
         <div style="background:#E8E0D0;padding:16px 20px;margin-bottom:20px;">
           <p style="font-size:11px;letter-spacing:0.15em;text-transform:uppercase;color:#888;margin:0 0 4px;">${listing.category}</p>
           <p style="font-size:20px;font-weight:700;color:#1A1A14;margin:0 0 4px;">${listing.title}</p>
           <p style="font-size:13px;color:#888;margin:0 0 12px;">${listing.condition}</p>
           <p style="font-size:28px;font-weight:900;color:#C8613F;margin:0;">$${(listing.price/100).toFixed(0)}</p>
         </div>
         <a href="${listingUrl}" style="display:inline-block;background:#C8613F;color:white;padding:14px 28px;font-size:14px;font-weight:600;text-decoration:none;">View this piece →</a>
         <p style="font-size:12px;color:#888;line-height:1.6;margin:18px 0 0;">Maker, tribe and age details are seller-stated unless marked verified.</p>
         <p style="font-size:11px;color:#aaa;margin:14px 0 0;"><a href="${unsubUrl}" style="color:#aaa;">Stop these alerts</a></p>`
      ));
    }
  } catch(err) { console.error('Alert fire error:', err.message); }
}

// ── AI LISTING ASSISTANT ──────────────────────────────────────────────────────

const ANTHROPIC_API_KEY = process.env.ANTHROPIC_API_KEY || '';

function claudeRequest(body) {
  return new Promise((resolve, reject) => {
    const payload = JSON.stringify(body);
    const req = https.request({
      hostname: 'api.anthropic.com',
      path: '/v1/messages',
      method: 'POST',
      headers: {
        'x-api-key': ANTHROPIC_API_KEY,
        'anthropic-version': '2023-06-01',
        'content-type': 'application/json',
        'content-length': Buffer.byteLength(payload)
      }
    }, res => {
      let data = '';
      res.on('data', c => data += c);
      res.on('end', () => {
        try { resolve(JSON.parse(data)); }
        catch(e) { reject(new Error('Claude parse error: ' + data)); }
      });
    });
    req.on('error', reject);
    req.write(payload);
    req.end();
  });
}

// POST /ai/analyze-listing — accepts one photo (multipart), returns AI-generated listing fields
app.post('/ai/analyze-listing', upload.single('photo'), async (req, res) => {
  try {
    if (!ANTHROPIC_API_KEY) return res.status(503).json({ error: 'AI assist not configured' });
    if (!req.file) return res.status(400).json({ error: 'Photo required' });

    const imageData = fs.readFileSync(req.file.path).toString('base64');
    const mimeType  = req.file.mimetype || 'image/jpeg';

    // Clean up temp file
    fs.unlink(req.file.path, () => {});

    const response = await claudeRequest({
      model: 'claude-sonnet-5-5',
      max_tokens: 1024,
      messages: [{
        role: 'user',
        content: [
          {
            type: 'image',
            source: { type: 'base64', media_type: mimeType, data: imageData }
          },
          {
            type: 'text',
            text: `You are helping a seller draft a marketplace listing for Native American art. Analyze this photo and describe ONLY what is visibly present.

STRICT RULES (these protect sellers and buyers under the federal Indian Arts and Crafts Act):
- Never state or guess the maker, artist, tribe, or pueblo from appearance alone. Only mention a name if a signature, tag, or label is clearly legible in the photo, and then phrase it as "appears to be signed ..." (unverified).
- Never use the words "authentic", "genuine", "certified", or "handmade by" unless supplied by the seller. You cannot verify authenticity from a photo.
- Describe form, materials you can see, technique cues, markings, and condition (chips, cracks, repairs, wear) honestly.
${NATIVE_ART_KNOWLEDGE}

Return ONLY valid JSON with these exact fields:
{
  "title": "specific descriptive title following the TITLE FORMULA above (object type + style it appears consistent with + colors + motif or technique + size if known, 6-12 words; no maker or tribe unless a legible signature is visible)",
  "category": "one of: Acoma Pottery, Hopi Pottery, Santa Clara Pottery, San Ildefonso Pottery, Zuni Pottery, Micaceous Pottery, Storytellers, Other Pueblo Pottery, Bracelets & Cuffs, Rings, Necklaces, Earrings, Zuni Inlay & Needlepoint, Heishi & Beadwork Jewelry, Concho Belts & Buckles, Navajo Rugs, Navajo Weavings, Blankets & Textiles, Baskets, Katsina Carvings, Fetishes & Carvings, Paintings, Prints & Drawings, Beadwork, Other (choose a category only when the style is clearly visible; otherwise Other)",
  "condition": "one of: New, Like New, Good, Fair, Poor",
  "description": "2-4 sentences describing only what is visible: form, size cues, materials, decoration, markings, and any visible damage or repair. Be honest about wear. Do not claim a maker, tribe, age, or authenticity.",
  "keywords": "comma-separated search terms: object type, visible materials, visible style terms, any legible signature text",
  "seller_must_confirm": "comma-separated list of facts the seller must supply and document: maker/artist, tribe or pueblo, approximate year, provenance, materials, dimensions",
  "price_min": estimated low end resale price in USD as integer,
  "price_max": estimated high end resale price in USD as integer,
  "price_note": "one sentence explaining the price estimate; note that maker, age, and provenance heavily affect value"
}

If you cannot identify the item clearly, still return JSON but set title to "Native American Art Item" and category to "Other".

IMPORTANT: Return raw JSON only — no markdown, no code fences, no explanation. Start your response with { and end with }.`
          }
        ]
      }]
    });

    if (response.error) throw new Error(response.error.message || 'Claude API error');

    const text = response.content?.[0]?.text || '';
    console.log('[AI assist] raw response:', text.slice(0, 500));
    // Strip markdown code fences if Claude wrapped the JSON
    const stripped = text.replace(/```(?:json)?[\r\n]*/gi, '').replace(/```/g, '').trim();
    // Find the outermost {...} block (greedy, last resort brute-force)
    let result;
    try {
      // First: try parsing the whole stripped response directly
      result = JSON.parse(stripped);
    } catch(_) {
      // Second: find the first { and last } and parse between them
      const start = stripped.indexOf('{');
      const end   = stripped.lastIndexOf('}');
      if (start === -1 || end === -1 || end <= start) {
        throw new Error('No JSON object in AI response: ' + text.slice(0, 300));
      }
      try {
        result = JSON.parse(stripped.slice(start, end + 1));
      } catch(parseErr) {
        throw new Error('JSON parse failed: ' + parseErr.message + ' | raw: ' + text.slice(0, 300));
      }
    }

    res.json({ success: true, ...result });
  } catch(err) {
    console.error('AI analyze error:', err.message);
    res.status(500).json({ error: err.message });
  }
});

// ── ROUTES ───────────────────────────────────────────────────────────────────

app.get('/', (req, res) => res.sendFile(path.join(__dirname, 'index.html')));
app.get('/shop', (req, res) => res.sendFile(path.join(__dirname, 'goodkit-marketplace.html')));
app.get('/marketplace', (req, res) => res.sendFile(path.join(__dirname, 'goodkit-marketplace.html')));
// Seller login links carry ?token=. Send those to the portal so the token is not dropped by the redirect.
app.get('/sell', (req, res) => {
  if (req.query.token) return res.redirect(302, '/portal?token=' + encodeURIComponent(String(req.query.token)));
  res.redirect(301, '/sell-your-gear');
});
app.get('/sell-your-gear.html', (req, res) => res.redirect(301, '/sell-your-gear'));
app.get('/portal',         (req, res) => res.sendFile(path.join(__dirname, 'goodkit-seller-portal.html')));
app.get('/sell-your-gear', (req, res) => res.sendFile(path.join(__dirname, 'sell-your-gear.html')));
app.get('/about',          (req, res) => res.sendFile(path.join(__dirname, 'about.html')));
app.get('/terms',          (req, res) => res.sendFile(path.join(__dirname, 'terms.html')));
// Journal (blog): /blog and /blog/<slug> map to static files in /blog
app.get(['/blog', '/blog/'], (req, res) => res.sendFile(path.join(__dirname, 'blog', 'index.html')));
app.get('/blog/:slug', (req, res, next) => {
  const slug = req.params.slug;
  if (!/^[a-z0-9-]+$/.test(slug) || slug === 'index') return next();
  const f = path.join(__dirname, 'blog', slug + '.html');
  if (!fs.existsSync(f)) return next();
  res.sendFile(f);
});
app.get('/privacy',        (req, res) => res.sendFile(path.join(__dirname, 'privacy.html')));
app.get('/seller-portal',  (req, res) => res.sendFile(path.join(__dirname, 'goodkit-seller-portal.html')));
app.get('/health', (req, res) => res.json({ status: 'Heirloom Marketplace running' }));

// Seller onboarding via Stripe Connect Express
app.post('/seller/onboard', async (req, res) => {
  try {
    const { email, name, phone, dob_day, dob_month, dob_year, address_line1, address_city, address_state, address_zip } = req.body;
    if (!email || !name) return res.status(400).json({ error: 'Email and name required' });
    const nameParts  = name.trim().split(' ');
    const individual = { first_name: nameParts[0], last_name: nameParts.slice(1).join(' ') || 'Seller', email };
    if (phone) individual.phone = phone;
    if (dob_day && dob_month && dob_year) individual.dob = { day: parseInt(dob_day), month: parseInt(dob_month), year: parseInt(dob_year) };
    if (address_line1 && address_city && address_zip) individual.address = { line1: address_line1, city: address_city, state: address_state || 'CO', postal_code: address_zip, country: 'US' };
    const account = await stripe.accounts.create({
      type: 'express', country: 'US', email,
      business_type: 'individual', individual,
      capabilities: { card_payments: { requested: true }, transfers: { requested: true } },
      business_profile: {
        url: BASE_URL,
        mcc: '5971',
        product_description: 'Pre-owned Native American art, pottery, textiles, and jewelry sold through Heirloom Trades marketplace'
      },
      settings: { payouts: { schedule: { interval: 'manual' } } },
      metadata: { seller_name: name, seller_email: email }
    });
    const accountLink = await stripe.accountLinks.create({
      account: account.id,
      refresh_url: `${BASE_URL}/goodkit-seller-portal.html?reauth=true&account=${account.id}`,
      return_url:  `${BASE_URL}/goodkit-seller-portal.html?onboarded=true&account=${account.id}`,
      type: 'account_onboarding',
      collection_options: { fields: 'currently_due', future_requirements: 'omit' }
    });
    res.json({ url: accountLink.url, accountId: account.id });
  } catch(err) { console.error('Onboard error:', err); res.status(500).json({ error: err.message }); }
});

// Save Stripe account ID to seller's listings after onboarding
app.post('/seller/stripe-account', (req, res) => {
  try {
    const { token, stripe_account_id } = req.body;
    if (!token || !stripe_account_id) return res.status(400).json({ error: 'token and stripe_account_id required' });
    const session = db.prepare("SELECT * FROM seller_sessions WHERE token=? AND used=1").get(token);
    if (!session) return res.status(401).json({ error: 'Invalid session' });
    // Save to ALL sessions for this email — survives future sign-ins and listing changes
    db.prepare("UPDATE seller_sessions SET stripe_account_id=? WHERE email=?").run(stripe_account_id, session.email);
    // Mirror to listings for checkout transfer_data lookups
    db.prepare("UPDATE listings SET stripe_account_id=? WHERE seller_email=?").run(stripe_account_id, session.email);
    res.json({ success: true });
  } catch(err) { res.status(500).json({ error: err.message }); }
});

// Save seller shipping address (for Shippo label generation)
app.post('/seller/shipping-address', (req, res) => {
  try {
    const { token, name, street1, city, state, zip, phone } = req.body;
    if (!token || !name || !street1 || !city || !state || !zip) return res.status(400).json({ error: 'All address fields required' });
    const session = db.prepare("SELECT * FROM seller_sessions WHERE token=? AND used=1").get(token);
    if (!session) return res.status(401).json({ error: 'Invalid session' });
    // Update all sessions for this email so address persists across sign-ins
    db.prepare(`UPDATE seller_sessions SET ship_name=?, ship_street1=?, ship_city=?, ship_state=?, ship_zip=?, ship_phone=? WHERE email=? AND used=1`)
      .run(name.trim(), street1.trim(), city.trim(), state.trim(), zip.trim(), phone?.trim() || '', session.email);
    res.json({ success: true });
  } catch(err) { res.status(500).json({ error: err.message }); }
});

app.get('/seller/status/:accountId', async (req, res) => {
  try {
    const account = await stripe.accounts.retrieve(req.params.accountId);
    res.json({ ready: account.charges_enabled && account.payouts_enabled, detailsSubmitted: account.details_submitted });
  } catch(err) { res.status(500).json({ error: err.message }); }
});

// Magic link auth — seller only (no staff role in Heirloom)
app.post('/seller/magic-link', async (req, res) => handleMagicLink(req, res));
app.post('/seller/auth/request',  async (req, res) => handleMagicLink(req, res));

// Buyer magic link — sends login link that returns to listing checkout
app.post('/buyer/magic-link', async (req, res) => {
  try {
    const { email, listingId } = req.body;
    if (!email) return res.status(400).json({ error: 'Email required' });
    const emailClean = email.toLowerCase().trim();
    const token     = uuidv4() + uuidv4();
    const expiresAt = new Date(Date.now() + 30 * 60 * 1000).toISOString(); // 30 min
    db.prepare("INSERT INTO seller_sessions (id, email, token, role, expires_at) VALUES (?, ?, ?, 'buyer', ?)").run(uuidv4(), emailClean, token, expiresAt);
    const returnUrl = listingId ? `/listing/${listingId}?buyerToken=${token}` : `/shop?buyerToken=${token}`;
    const link = `${BASE_URL}${returnUrl}`;
    await sendEmail(email, 'Your Heirloom checkout link', emailTemplate('Complete your purchase',
      `<p style="font-size:15px;color:#1A1A14;line-height:1.7;margin:0 0 20px;">Click below to continue to checkout. Link expires in 30 minutes.</p>
       <a href="${link}" style="display:inline-block;background:#C8613F;color:white;padding:14px 28px;font-size:14px;font-weight:600;text-decoration:none;">Continue to checkout →</a>
       <p style="font-size:12px;color:#888;margin:20px 0 0;">If you didn't request this, ignore this email.</p>`
    ));
    res.json({ success: true });
  } catch(err) { res.status(500).json({ error: err.message }); }
});

// Verify buyer token — returns profile info for pre-filling checkout
app.get('/buyer/verify', (req, res) => {
  try {
    const { token } = req.query;
    if (!token) return res.status(400).json({ error: 'Token required' });
    const session = db.prepare("SELECT * FROM seller_sessions WHERE token=? AND role='buyer'").get(token);
    if (!session) return res.status(401).json({ error: 'Invalid or expired token' });
    if (new Date(session.expires_at) < new Date()) return res.status(401).json({ error: 'Token expired' });
    // Mark used and issue long-lived session
    db.prepare("UPDATE seller_sessions SET used=1 WHERE token=?").run(token);
    const sessionToken  = uuidv4();
    const sessionExpiry = new Date(Date.now() + 30 * 24 * 60 * 60 * 1000).toISOString();
    db.prepare("INSERT INTO seller_sessions (id, email, token, role, expires_at, used) VALUES (?, ?, ?, 'buyer', ?, 1)").run(uuidv4(), session.email, sessionToken, sessionExpiry);
    // Pull most recent purchase info to pre-fill
    const lastSale = db.prepare("SELECT * FROM sales WHERE buyer_email=? ORDER BY created_at DESC LIMIT 1").get(session.email);
    // Buyer wallet balance (sellers who also buy use their seller wallet with 1.10x buying power)
    const walletRow = db.prepare("SELECT SUM(amount) as bal FROM seller_wallet_events WHERE seller_email=?").get(session.email);
    const walletBalance = Math.max(0, walletRow?.bal || 0);
    const walletBuyingPower = Math.round(walletBalance * 1.10);
    res.json({ success: true, sessionToken, email: session.email, name: lastSale?.buyer_name||'', street1: lastSale?.buyer_street1||'', city: lastSale?.buyer_city||'', state: lastSale?.buyer_state||'', zip: lastSale?.buyer_zip||'', walletBalance, walletBuyingPower });
  } catch(err) { res.status(500).json({ error: err.message }); }
});

// Get buyer wallet balance — for logged-in buyers at checkout
app.get('/buyer/wallet', (req, res) => {
  try {
    const token = req.headers['x-session-token'] || req.query.token;
    if (!token) return res.status(401).json({ error: 'Token required' });
    const session = db.prepare("SELECT * FROM seller_sessions WHERE token=? AND role='buyer' AND used=1").get(token);
    if (!session) return res.status(401).json({ error: 'Invalid session' });
    if (new Date(session.expires_at) < new Date()) return res.status(401).json({ error: 'Session expired' });
    const walletRow = db.prepare("SELECT SUM(amount) as bal FROM seller_wallet_events WHERE seller_email=?").get(session.email);
    const walletBalance = Math.max(0, walletRow?.bal || 0);
    const walletBuyingPower = Math.round(walletBalance * 1.10);
    res.json({ success: true, email: session.email, walletBalance, walletBuyingPower });
  } catch(err) { res.status(500).json({ error: err.message }); }
});
async function handleMagicLink(req, res) {
  try {
    const { email } = req.body;
    if (!email) return res.status(400).json({ error: 'Email required' });
    const emailClean = email.toLowerCase().trim();
    const token     = uuidv4() + uuidv4();
    const expiresAt = new Date(Date.now() + 7 * 24 * 60 * 60 * 1000).toISOString();
    db.prepare("INSERT INTO seller_sessions (id, email, token, role, expires_at) VALUES (?, ?, ?, 'seller', ?)").run(uuidv4(), emailClean, token, expiresAt);
    const link = `${BASE_URL}/portal?token=${token}`;
    const sent = await sendEmail(email, 'Your Heirloom Seller Portal Login', emailTemplate('Seller Portal Access',
      `<p style="font-size:15px;color:#1A1A14;line-height:1.7;margin:0 0 20px;">Click below to access your seller portal. Link expires in 30 minutes.</p>
       <a href="${link}" style="display:inline-block;background:#C8613F;color:white;padding:14px 28px;font-size:14px;font-weight:600;text-decoration:none;">Access Portal →</a>
       <p style="font-size:12px;color:#888;margin:20px 0 0;">If you didn't request this, ignore this email.</p>`
    ));
    if (!sent) return res.status(502).json({ error: 'We could not send the email right now. Please try again shortly or contact support.' });
    res.json({ success: true, message: 'Login link sent to ' + email });
  } catch(err) { console.error('Magic link error:', err); res.status(500).json({ error: err.message }); }
}

function handleVerifyToken(req, res) {
  try {
    const { token } = req.query;
    if (!token) return res.status(400).json({ error: 'Token required' });
    const session = db.prepare("SELECT * FROM seller_sessions WHERE token = ? AND used = 0").get(token);
    if (!session) return res.status(401).json({ error: 'Invalid or expired link.' });
    if (new Date(session.expires_at) < new Date()) return res.status(401).json({ error: 'This link has expired. Please request a new one.' });
    db.prepare("UPDATE seller_sessions SET used = 1 WHERE token = ?").run(token);
    // Create a persistent session token
    const sessionToken = uuidv4();
    const sessionExpiry = new Date(Date.now() + 30 * 24 * 60 * 60 * 1000).toISOString();
    db.prepare("INSERT INTO seller_sessions (id, email, token, role, expires_at, used) VALUES (?, ?, ?, 'seller', ?, 1)").run(uuidv4(), session.email, sessionToken, sessionExpiry);
    res.json({ success: true, sessionToken, email: session.email, role: 'seller' });
  } catch(err) { res.status(500).json({ error: err.message }); }
}
app.get('/seller/verify-token', handleVerifyToken);
app.get('/seller/auth/verify',  handleVerifyToken);

// ── SELLER WALLET ─────────────────────────────────────────────────────────────

// Get wallet balance + history
app.get('/seller/wallet', (req, res) => {
  const token = req.headers['x-session-token'] || req.query.token;
  if (!token) return res.status(401).json({ error: 'Token required' });
  const session = db.prepare("SELECT * FROM seller_sessions WHERE token=? AND used=1").get(token);
  if (!session || session.role !== 'seller') return res.status(401).json({ error: 'Invalid session' });
  if (new Date(session.expires_at) < new Date()) return res.status(401).json({ error: 'Session expired' });
  try {
    const events = db.prepare("SELECT * FROM seller_wallet_events WHERE seller_email=? ORDER BY created_at DESC LIMIT 50").all(session.email);
    const pending = db.prepare("SELECT * FROM seller_payout_requests WHERE seller_email=? AND status='pending'").all(session.email);
    // Wallet balance = sum of all events (credits positive, debits negative)
    const walletRow = db.prepare("SELECT SUM(amount) as bal FROM seller_wallet_events WHERE seller_email=?").get(session.email);
    const earnedRow = db.prepare("SELECT SUM(amount) as earned FROM seller_wallet_events WHERE seller_email=? AND type='credit'").get(session.email);
    const balance = Math.max(0, walletRow.bal || 0);
    res.json({
      balance,
      totalEarned: earnedRow.earned || 0,
      buyingPower: Math.round(balance * 1.10), // 10% boost
      events,
      pendingPayouts: pending
    });
  } catch(err) { res.status(500).json({ error: err.message }); }
});

// Request payout — seller requests bank transfer of their wallet balance
app.post('/seller/wallet/payout', async (req, res) => {
  const token = req.headers['x-session-token'] || req.body.token;
  if (!token) return res.status(401).json({ error: 'Token required' });
  const session = db.prepare("SELECT * FROM seller_sessions WHERE token=? AND used=1").get(token);
  if (!session || session.role !== 'seller') return res.status(401).json({ error: 'Invalid session' });
  if (new Date(session.expires_at) < new Date()) return res.status(401).json({ error: 'Session expired' });
  try {
    const walletRow = db.prepare("SELECT SUM(amount) as bal FROM seller_wallet_events WHERE seller_email=?").get(session.email);
    const balance = Math.max(0, walletRow.bal || 0);
    if (balance < 100) return res.status(400).json({ error: 'Minimum payout is $1.00' });
    // Check no pending payout already
    const existing = db.prepare("SELECT id FROM seller_payout_requests WHERE seller_email=? AND status='pending'").get(session.email);
    if (existing) return res.status(400).json({ error: 'You already have a pending payout request.' });
    // Create payout request
    const reqId = uuidv4();
    db.prepare("INSERT INTO seller_payout_requests (id,seller_email,amount,status) VALUES (?,?,?,'pending')").run(reqId, session.email, balance);
    // Log wallet debit event (zeroes out balance)
    db.prepare("INSERT INTO seller_wallet_events (id,seller_email,amount,type,description) VALUES (?,?,?,?,?)").run(uuidv4(), session.email, -balance, 'payout_request', `Payout request ${reqId}`);
    // Alert admin
    await sendEmail(NOTIFY_EMAIL, `[Heirloom] Payout Request: ${session.email}`,
      `Seller: ${session.email}\nAmount: $${(balance/100).toFixed(2)}\nRequest ID: ${reqId}\n\nProcess via Stripe or bank transfer, then mark complete:\nPOST /admin/wallet/complete-payout?adminKey=KEY&requestId=${reqId}`
    ).catch(()=>{});
    // Confirm to seller
    await sendEmail(session.email, 'Heirloom Payout Requested', emailTemplate('Payout Requested',
      `<p style="font-size:15px;color:#1A1A14;line-height:1.7;margin:0 0 20px;">Your payout of <strong>$${(balance/100).toFixed(2)}</strong> has been requested. We'll process it within 1–2 business days and send you a confirmation.</p>`
    )).catch(()=>{});
    res.json({ success: true, amount: balance, message: `Payout of $${(balance/100).toFixed(2)} requested. Processing within 1–2 business days.` });
  } catch(err) { res.status(500).json({ error: err.message }); }
});

// Admin: complete a payout request — fires actual Stripe transfer to seller's connected account
app.post('/admin/wallet/complete-payout', async (req, res) => {
  const key = req.headers['x-admin-key'] || req.query.key || req.query.adminKey || req.body?.adminKey;
  if (key !== process.env.ADMIN_KEY) return res.status(401).json({ error: 'Unauthorized' });
  const { requestId } = req.body;
  if (!requestId) return res.status(400).json({ error: 'requestId required' });
  try {
    const pr = db.prepare("SELECT * FROM seller_payout_requests WHERE id=?").get(requestId);
    if (!pr) return res.status(404).json({ error: 'Request not found' });
    if (pr.status === 'paid') return res.status(400).json({ error: 'Already paid' });

    // Look up seller's Stripe connected account from their most recent listing
    const sellerListing = db.prepare("SELECT stripe_account_id FROM listings WHERE seller_email=? AND stripe_account_id IS NOT NULL AND stripe_account_id != '' ORDER BY created_at DESC LIMIT 1").get(pr.seller_email);
    let stripeTransferId = null;

    if (sellerListing?.stripe_account_id && sellerListing.stripe_account_id.startsWith('acct_')) {
      // Fire Stripe transfer to seller's connected account
      const transfer = await stripe.transfers.create({
        amount:      pr.amount,
        currency:    'usd',
        destination: sellerListing.stripe_account_id,
        description: `Heirloom wallet payout — request ${requestId}`
      });
      stripeTransferId = transfer.id;
    }
    // Mark paid regardless (admin may also do manual bank/Venmo for sellers without Stripe)
    db.prepare("UPDATE seller_payout_requests SET status='paid', processed_at=datetime('now'), stripe_transfer_id=? WHERE id=?").run(stripeTransferId || null, requestId);

    // Email seller confirmation
    await sendEmail(pr.seller_email, 'Heirloom Payout Sent', emailTemplate('Your Payout Is On Its Way',
      `<p style="font-size:15px;color:#1A1A14;line-height:1.7;margin:0 0 20px;">Your payout of <strong>$${(pr.amount/100).toFixed(2)}</strong> has been sent${stripeTransferId ? ' via Stripe' : ''}. It typically arrives within 1–3 business days.</p>`
    )).catch(()=>{});

    res.json({ success: true, seller: pr.seller_email, amount: pr.amount, stripeTransferId });
  } catch(err) { res.status(500).json({ error: err.message }); }
});

// Admin: list pending payout requests
app.get('/admin/wallet/pending-payouts', (req, res) => {
  const key = req.headers['x-admin-key'] || req.query.key || req.query.adminKey;
  if (key !== process.env.ADMIN_KEY) return res.status(401).json({ error: 'Unauthorized' });
  try {
    const requests = db.prepare("SELECT * FROM seller_payout_requests WHERE status='pending' ORDER BY created_at ASC").all();
    res.json({ pending: requests.map(r => ({ ...r, amount_dollars: (r.amount/100).toFixed(2) })) });
  } catch(err) { res.status(500).json({ error: err.message }); }
});

// ── BRAND PAGES ───────────────────────────────────────────────────────────────

// Get brand page + listings
app.get('/brand/:slug', (req, res) => {
  try {
    const slug = req.params.slug.toLowerCase();
    // Find brand — either exact slug match or partial name match
    const brandPage = db.prepare("SELECT * FROM brand_pages WHERE slug=?").get(slug);
    // Auto-generate brand name from slug if no brand_page record
    const brandName = brandPage?.name || slug.split('-').map(w => w.charAt(0).toUpperCase() + w.slice(1)).join(' ');
    // Fetch listings matching brand (case-insensitive)
    const listings = db.prepare(`
      SELECT * FROM listings
      WHERE (LOWER(brand)=LOWER(?) OR LOWER(title) LIKE LOWER(?))
        AND status='approved'
      ORDER BY created_at DESC
    `).all(brandName, `%${slug.replace(/-/g,' ')}%`);
    res.json({
      brand: brandPage || { slug, name: brandName, tagline: '', logo_url: '', accent_color: '#C8613F' },
      listings: listings.map(l => ({ ...l, photos: JSON.parse(l.photos || '[]'), price: l.price / 100 })),
      count: listings.length
    });
  } catch(err) { res.status(500).json({ error: err.message }); }
});

// List all brands that have active listings
app.get('/brands', (req, res) => {
  try {
    const brands = db.prepare(`
      SELECT brand, COUNT(*) as count FROM listings
      WHERE brand IS NOT NULL AND brand != '' AND status='approved'
      GROUP BY brand ORDER BY count DESC
    `).all();
    res.json({ brands });
  } catch(err) { res.status(500).json({ error: err.message }); }
});

// Admin: upsert brand page
app.post('/admin/brand', (req, res) => {
  const key = req.headers['x-admin-key'] || req.query.key || req.query.adminKey || req.body?.adminKey;
  if (key !== process.env.ADMIN_KEY) return res.status(401).json({ error: 'Unauthorized' });
  try {
    const { slug, name, tagline, logo_url, accent_color } = req.body;
    if (!slug || !name) return res.status(400).json({ error: 'slug and name required' });
    const existing = db.prepare("SELECT id FROM brand_pages WHERE slug=?").get(slug);
    if (existing) {
      db.prepare("UPDATE brand_pages SET name=?,tagline=?,logo_url=?,accent_color=? WHERE slug=?").run(name, tagline||'', logo_url||'', accent_color||'#C8613F', slug);
    } else {
      db.prepare("INSERT INTO brand_pages (id,slug,name,tagline,logo_url,accent_color) VALUES (?,?,?,?,?,?)").run(uuidv4(), slug, name, tagline||'', logo_url||'', accent_color||'#C8613F');
    }
    res.json({ success: true });
  } catch(err) { res.status(500).json({ error: err.message }); }
});

// ── REP PAGES ─────────────────────────────────────────────────────────────────

// Get rep page + listings
app.get('/rep/:slug', (req, res) => {
  try {
    const slug = req.params.slug.toLowerCase();
    const rep = db.prepare("SELECT * FROM rep_pages WHERE slug=?").get(slug);
    if (!rep) return res.status(404).json({ error: 'Rep page not found' });
    const listings = db.prepare(`
      SELECT * FROM listings
      WHERE seller_email=? AND status='approved'
      ORDER BY created_at DESC
    `).all(rep.seller_email);
    res.json({
      rep: { ...rep, brands: JSON.parse(rep.brands || '[]') },
      listings: listings.map(l => ({ ...l, photos: JSON.parse(l.photos || '[]'), price: l.price / 100 })),
      count: listings.length
    });
  } catch(err) { res.status(500).json({ error: err.message }); }
});

// Admin: create or update rep page
app.post('/admin/rep', (req, res) => {
  const key = req.headers['x-admin-key'] || req.query.key || req.query.adminKey || req.body?.adminKey;
  if (key !== process.env.ADMIN_KEY) return res.status(401).json({ error: 'Unauthorized' });
  try {
    const { slug, seller_email, name, bio, logo_url, brands } = req.body;
    if (!slug || !seller_email || !name) return res.status(400).json({ error: 'slug, seller_email, and name required' });
    const existing = db.prepare("SELECT id FROM rep_pages WHERE slug=?").get(slug);
    if (existing) {
      db.prepare("UPDATE rep_pages SET seller_email=?,name=?,bio=?,logo_url=?,brands=? WHERE slug=?").run(seller_email, name, bio||'', logo_url||'', JSON.stringify(brands||[]), slug);
    } else {
      db.prepare("INSERT INTO rep_pages (id,slug,seller_email,name,bio,logo_url,brands) VALUES (?,?,?,?,?,?,?)").run(uuidv4(), slug, seller_email, name, bio||'', logo_url||'', JSON.stringify(brands||[]));
    }
    res.json({ success: true, url: `${BASE_URL}/rep/${slug}` });
  } catch(err) { res.status(500).json({ error: err.message }); }
});

// Seller: update their own brand tag on a listing
app.patch('/listings/:id/brand', (req, res) => {
  const token = req.headers['x-session-token'] || req.body.token;
  if (!token) return res.status(401).json({ error: 'Token required' });
  const session = db.prepare("SELECT * FROM seller_sessions WHERE token=? AND used=1").get(token);
  if (!session) return res.status(401).json({ error: 'Invalid session' });
  try {
    const listing = db.prepare("SELECT * FROM listings WHERE id=?").get(req.params.id);
    if (!listing) return res.status(404).json({ error: 'Listing not found' });
    if (listing.seller_email !== session.email) return res.status(403).json({ error: 'Unauthorized' });
    const { brand } = req.body;
    db.prepare("UPDATE listings SET brand=? WHERE id=?").run(brand || null, req.params.id);
    res.json({ success: true, brand: brand || null });
  } catch(err) { res.status(500).json({ error: err.message }); }
});

// One-click listing actions from lifecycle emails
app.get('/listing/action', async (req, res) => {
  try {
    const { token } = req.query;
    if (!token) return res.status(400).send('Missing token');

    const row = db.prepare("SELECT * FROM listing_action_tokens WHERE token = ? AND used = 0").get(token);
    if (!row) return res.status(410).send(`
      <html><body style="font-family:sans-serif;text-align:center;padding:60px 20px;">
        <h2>Link expired or already used</h2>
        <p>Visit <a href="https://heirloomtrades.com/sell">your seller portal</a> to manage your listings.</p>
      </body></html>
    `);
    if (new Date(row.expires_at) < new Date()) {
      return res.status(410).send(`
        <html><body style="font-family:sans-serif;text-align:center;padding:60px 20px;">
          <h2>This link has expired</h2>
          <p>Visit <a href="https://heirloomtrades.com/sell">your seller portal</a> to manage your listings.</p>
        </body></html>
      `);
    }

    // Mark token used
    db.prepare("UPDATE listing_action_tokens SET used = 1 WHERE token = ?").run(token);

    const listing = db.prepare("SELECT * FROM listings WHERE id = ?").get(row.listing_id);
    const action  = row.action;

    if (action === 'still_available') {
      // Bump reminded_at so lifecycle doesn't re-nudge, extend expiry by 30 days
      const newExpiry = new Date(Date.now() + 30 * 24 * 60 * 60 * 1000).toISOString();
      db.prepare("UPDATE listings SET reminded_at = ?, expires_at = ? WHERE id = ?")
        .run(new Date().toISOString(), newExpiry, row.listing_id);
    } else if (action === 'mark_sold') {
      db.prepare("UPDATE listings SET status = 'sold_elsewhere', deactivated_at = ? WHERE id = ?")
        .run(new Date().toISOString(), row.listing_id);
    } else if (action === 'reactivate') {
      const newExpiry = new Date(Date.now() + 30 * 24 * 60 * 60 * 1000).toISOString();
      db.prepare("UPDATE listings SET status = 'approved', reminded_at = NULL, final_warned_at = NULL, expires_at = ?, deactivated_at = NULL WHERE id = ?")
        .run(newExpiry, row.listing_id);
    }
    // 'lower_price' just sends them to the portal — no server action needed

    // Issue a fresh magic-link session so seller lands logged in
    const sessionToken  = uuidv4();
    const sessionExpiry = new Date(Date.now() + 30 * 24 * 60 * 60 * 1000).toISOString();
    db.prepare("INSERT INTO seller_sessions (id, email, token, role, expires_at, used) VALUES (?, ?, ?, 'seller', ?, 1)")
      .run(uuidv4(), row.seller_email, sessionToken, sessionExpiry);

    const messages = {
      still_available: `✓ Great! Your listing for <strong>${listing ? listing.title : 'your item'}</strong> has been refreshed for another 30 days.`,
      lower_price:     `Use the portal to update the price on your listing.`,
      mark_sold:       `Your listing for <strong>${listing ? listing.title : 'your item'}</strong> has been marked as sold. Nice work!`,
      reactivate:      `✓ Your listing for <strong>${listing ? listing.title : 'your item'}</strong> has been reactivated for another 30 days.`
    };
    const portalUrl = `https://heirloomtrades.com/seller-portal?token=${sessionToken}`;

    res.send(`
      <html>
      <head>
        <meta charset="utf-8"><link rel="stylesheet" href="/brand.css"><link rel="icon" type="image/png" sizes="32x32" href="/icon-32.png"><link rel="icon" type="image/png" sizes="192x192" href="/icon-192.png"><link rel="shortcut icon" href="/favicon.ico"><link rel="apple-touch-icon" href="/icon-180.png">
        <meta name="viewport" content="width=device-width,initial-scale=1">
        <title>Heirloom</title>
        <style>
          body{font-family:-apple-system,BlinkMacSystemFont,'Segoe UI',sans-serif;background:#f8f8f5;display:flex;align-items:center;justify-content:center;min-height:100vh;margin:0;padding:20px;box-sizing:border-box;}
          .card{background:#fff;border-radius:12px;padding:40px 32px;max-width:420px;width:100%;text-align:center;box-shadow:0 2px 16px rgba(0,0,0,0.08);}
          .icon{font-size:48px;margin-bottom:16px;}
          h2{margin:0 0 12px;font-size:22px;color:#1a1a14;}
          p{color:#666;font-size:15px;line-height:1.6;margin:0 0 24px;}
          a.btn{display:inline-block;background:#C8613F;color:#fff;padding:14px 28px;border-radius:8px;text-decoration:none;font-weight:600;font-size:15px;}
          .logo{font-size:13px;color:#aaa;margin-top:24px;}
        </style>
        <meta http-equiv="refresh" content="4; url=${portalUrl}">
      </head>
      <body>
        <div class="card">
          <div class="icon">${action === 'still_available' || action === 'reactivate' ? '✅' : action === 'mark_sold' ? '🎉' : '💲'}</div>
          <h2>${action === 'still_available' ? 'Listing refreshed!' : action === 'reactivate' ? 'Listing reactivated!' : action === 'mark_sold' ? 'Marked as sold!' : 'Update your price'}</h2>
          <p>${messages[action] || ''}</p>
          <p style="font-size:13px;color:#aaa;margin-bottom:16px;">Taking you to your portal in a moment…</p>
          <a class="btn" href="${portalUrl}">Go to Seller Portal →</a>
          <div class="logo">Heirloom · heirloomtrades.com</div>
        </div>
      </body>
      </html>
    `);
  } catch(err) {
    console.error('[listing/action] ERROR:', err.message, err.stack);
    res.status(500).send(`Something went wrong (${err.message}). Please visit <a href="https://heirloomtrades.com/sell">heirloomtrades.com/sell</a>.`);
  }
});

app.get('/seller/portal', (req, res) => {
  try {
    const { token } = req.query;
    if (!token) return res.status(401).json({ error: 'Token required' });
    const session = db.prepare("SELECT * FROM seller_sessions WHERE token = ? AND used = 1").get(token);
    if (!session || session.role !== 'seller') return res.status(401).json({ error: 'Invalid session' });
    if (new Date(session.expires_at) < new Date()) return res.status(401).json({ error: 'Session expired' });
    const email    = session.email;
    const accountType = session.account_type || 'individual';
    const sellerTier  = effectiveSellerTier(email, accountType, session.seller_tier);
    const shopSlug    = session.shop_slug || null;
    const listings = db.prepare("SELECT * FROM listings WHERE seller_email = ? ORDER BY created_at DESC").all(email)
      .map(l => ({
        ...l,
        photos: JSON.parse(l.photos || '[]'),
        price:  l.price / 100,
        shipping_estimate: (l.shipping_estimate || 0) / 100,
        split:  calculateSplit(l.price, l.shipping_estimate || 0, null, accountType, sellerTier),
        label:  getLabelTier(l.weight_oz)
      }));
    // Unpaid checkout attempts are stored as 'pending' sales; they are not sales and are left out here.
    const sales = db.prepare("SELECT s.*, l.title, l.photos, l.category FROM sales s JOIN listings l ON s.listing_id=l.id WHERE l.seller_email=? AND s.status NOT IN ('pending','cancelled') ORDER BY s.created_at DESC").all(email)
      .map(s => {
        const isShip = (s.delivery_type || 'ship') === 'ship';
        return {
          ...s,
          photos:          JSON.parse(s.photos || '[]'),
          amount:          s.amount / 100,
          seller_payout:   s.seller_payout / 100,
          platform_payout: s.platform_payout / 100,
          insured_value:   (s.insured_value > 0 ? s.insured_value : insuredValueFor(s.amount)) / 100,
          signature_required: !!s.signature_required || needsSignature(s.amount, s.category),
          packing_photos:  (() => { try { return JSON.parse(s.packing_photos || '[]'); } catch (e) { return []; } })(),
          // Shipped sale, paid, no label yet: the seller must upload packed-box photos to get the label.
          needs_packing:   isShip && s.status === 'pending_shipment' && !s.label_url,
          packing:         isShip ? packingRequirements(s.category) : null
        };
      });
    const offers = db.prepare("SELECT o.*, l.title, l.price as list_price, l.photos FROM offers o JOIN listings l ON o.listing_id=l.id WHERE l.seller_email=? AND o.status IN ('pending','countered') ORDER BY o.created_at DESC").all(email)
      .map(o => ({
        ...o,
        photos:         JSON.parse(o.photos || '[]'),
        amount:         o.amount / 100,
        list_price:     o.list_price / 100,
        counter_amount: o.counter_amount ? o.counter_amount / 100 : null
      }));
    const threads = db.prepare("SELECT m.*, l.title as listing_title FROM messages m JOIN listings l ON m.listing_id=l.id WHERE l.seller_email=? OR m.from_email=? ORDER BY m.created_at DESC").all(email, email);
    res.json({
      success: true,
      seller: (() => {
        const anySession = db.prepare("SELECT stripe_account_id, ship_name, ship_street1, ship_city, ship_state, ship_zip, ship_phone FROM seller_sessions WHERE email=? AND used=1 AND stripe_account_id IS NOT NULL AND stripe_account_id != '' ORDER BY created_at DESC LIMIT 1").get(email);
        const addrSession = db.prepare("SELECT ship_name, ship_street1, ship_city, ship_state, ship_zip, ship_phone FROM seller_sessions WHERE email=? AND used=1 AND ship_street1 IS NOT NULL ORDER BY created_at DESC LIMIT 1").get(email);
        // Session rows are the source of truth — listings.stripe_account_id is a cache that can be lost
        const stripeId = session.stripe_account_id || anySession?.stripe_account_id || listings[0]?.stripe_account_id || null;
        // Backfill listings if session has the ID but listings don't (e.g. after accidental clearing)
        if (stripeId && stripeId.startsWith('acct_')) {
          db.prepare("UPDATE listings SET stripe_account_id=? WHERE seller_email=? AND (stripe_account_id IS NULL OR stripe_account_id='')").run(stripeId, email);
        }
        return {
          email,
          name: listings[0]?.seller_name || email,
          stripe_account_id: stripeId,
          stripe_connected: !!(stripeId && stripeId.startsWith('acct_')),
          seller_tier: sellerTier,
          shipping_address: addrSession ? {
            name:    addrSession.ship_name,
            street1: addrSession.ship_street1,
            city:    addrSession.ship_city,
            state:   addrSession.ship_state,
            zip:     addrSession.ship_zip,
            phone:   addrSession.ship_phone
          } : null
        };
      })(),
      account: {
        type:       accountType,
        isShop:     accountType === 'shop',
        shopSlug:   shopSlug,
        sellerTier: sellerTier,
        isFounding: sellerTier === 'founding',
        sellerPct:  (sellerTier === 'founding' || sellerTier === 'volume') ? 90 : 85,
        platformPct: (sellerTier === 'founding' || sellerTier === 'volume') ? 10 : 15,
        storefrontUrl: shopSlug ? `${SITE_URL}/shop/${shopSlug}` : null,
        donation_recipient:     session.donation_recipient || null,
        donation_recipient_url: session.donation_recipient_url || null,
        extra_donation_pct:     session.extra_donation_pct || 0
      },
      stats: {
        totalEarned:    sales.filter(s => s.status === 'paid_out').reduce((sum, s) => sum + s.seller_payout, 0),
        pendingPayout:  sales.filter(s => s.status === 'delivered').reduce((sum, s) => sum + s.seller_payout, 0),
        activeListings: listings.filter(l => l.status === 'approved').length,
        soldListings:   listings.filter(l => l.status === 'sold').length,
        totalViews:     listings.reduce((sum, l) => sum + (l.view_count || 0), 0),
        walletBalance:  (() => { const r = db.prepare("SELECT SUM(amount) as bal FROM seller_wallet_events WHERE seller_email=?").get(email); return Math.max(0, r?.bal || 0); })(),
        walletBuyingPower: (() => { const r = db.prepare("SELECT SUM(amount) as bal FROM seller_wallet_events WHERE seller_email=?").get(email); return Math.round(Math.max(0, r?.bal || 0) * 1.10); })()
      },
      listings, sales, offers, threads
    });
  } catch(err) { console.error('Portal error:', err); res.status(500).json({ error: err.message }); }
});

// Update seller donation preferences
app.patch('/seller/donation', (req, res) => {
  const token = req.headers['x-session-token'] || req.body.token || req.query.token;
  if (!token) return res.status(401).json({ error: 'Missing token' });
  const session = db.prepare("SELECT * FROM seller_sessions WHERE token=?").get(token);
  if (!session || new Date(session.expires_at) < new Date()) return res.status(401).json({ error: 'Invalid or expired session' });
  const { donation_recipient, donation_recipient_url, extra_donation_pct } = req.body;
  const pct = Math.min(30, Math.max(0, parseInt(extra_donation_pct) || 0));
  db.prepare("UPDATE seller_sessions SET donation_recipient=?, donation_recipient_url=?, extra_donation_pct=? WHERE id=?")
    .run(donation_recipient || null, donation_recipient_url || null, pct, session.id);
  res.json({ success: true, donation_recipient: donation_recipient || null, donation_recipient_url: donation_recipient_url || null, extra_donation_pct: pct });
});

// ── LISTINGS ─────────────────────────────────────────────────────────────────

app.post('/listings', upload.array('photos', 8), async (req, res) => {
  try {
    const { seller_name, seller_email, stripe_account_id: client_stripe_id, title, category, size, description, condition, price, shipping_estimate, weight_oz, keywords, ccx_code, allows_pickup } = req.body;
    const { maker_name, tribe_affiliation, year_made, provenance, materials, dimensions, iaca_attested } = req.body;
    if (!seller_name || !seller_email || !title || !price) return res.status(400).json({ error: 'Missing required fields' });
    // Trust layer: attestation, provenance, and prohibited-item screen
    const attested = iaca_attested === '1' || iaca_attested === 'true' || iaca_attested === true || iaca_attested === 'on';
    if (!attested) return res.status(400).json({ error: 'You must confirm the Indian Arts and Crafts Act attestation before listing.' });
    if (!provenance || provenance.trim().length < 10) return res.status(400).json({ error: 'Please describe where this piece came from (provenance). If the maker is unknown, say so and explain how you acquired it.' });
    const record = buildRecord(req.body);
    const makerGiven = maker_name && !/^\s*(unknown|n\/a|none|\?)?\s*$/i.test(maker_name);
    if (makerGiven && !record.basis) return res.status(400).json({ error: 'Please tell us how you know who made it (the Heirloom Record section).' });
    if (!record.paperwork) return res.status(400).json({ error: 'Please select the paperwork you have, or None (Heirloom Record section).' });
    if (!record.repairs) return res.status(400).json({ error: 'Please tell us about any repairs or restoration (Heirloom Record section).' });
    if (record.repairs === 'yes' && !record.repair_note) return res.status(400).json({ error: 'Please describe the repair or restoration.' });
    const blocked = screenProhibited(title, description, provenance, materials, keywords, record.method, record.repair_note, record.signature);
    if (blocked) return res.status(400).json({ error: blocked });
    // Fall back to session-stored stripe_account_id if client didn't send one
    const sellerSession = db.prepare("SELECT * FROM seller_sessions WHERE email=? AND used=1 AND stripe_account_id IS NOT NULL AND stripe_account_id != '' ORDER BY created_at DESC LIMIT 1").get(seller_email);
    const stripe_account_id = client_stripe_id || sellerSession?.stripe_account_id || null;
    // Payouts and shipping address are set up AFTER listing; a purchase is held until both exist (see purchase guard).
    const priceInCents  = Math.round(parseFloat(price) * 100);
    const shippingCents = Math.round(parseFloat(shipping_estimate || 0) * 100);
    const weightOz      = parseInt(weight_oz || 0) || 0;
    if (priceInCents < 100) return res.status(400).json({ error: 'Minimum price is $1.00' });
    const photos   = req.files ? req.files.map(f => '/uploads/' + f.filename) : [];
    if (!photos.length) return res.status(400).json({ error: 'At least one photo is required' });
    // Validate CCX code if provided
    let validCcxCode = null;
    if (false && ccx_code && ccx_code.trim()) { // CCX retired
      const ccxTeam = db.prepare("SELECT code FROM ccx_teams WHERE code=? AND status='active'").get(ccx_code.trim().toUpperCase());
      validCcxCode = ccxTeam ? ccxTeam.code : null;
    }
    const id       = uuidv4();
    const stripeId = (stripe_account_id && stripe_account_id.trim() !== '') ? stripe_account_id.trim() : null;
    const validDeliveryType = 'ship'; // delivery method chosen by buyer at checkout
    const allowsPickup = allows_pickup === '1' || allows_pickup === 'true' || allows_pickup === true ? 1 : 0;
    // Validate community_id if provided — must exist and be active
    let validCommunityId = null;
    if (false && req.body.community_id) { // communities retired
      const comm = db.prepare("SELECT id FROM communities WHERE id=? AND status='active'").get(req.body.community_id);
      validCommunityId = comm ? comm.id : null;
    }

    // Auto-generate SEO-optimized description if seller didn't write one (or wrote <20 chars)
    let finalDescription = (description || '').trim();
    if (finalDescription.length < 20 && process.env.ANTHROPIC_API_KEY) {
      try {
        const seoPrompt = `Write a 2-3 sentence factual description for a resale listing of Native American art. Include search terms naturally.

Item: ${title.trim()}
Category: ${category || 'Native American art'}
Condition: ${condition || 'Good'}
Materials (seller-stated): ${materials || 'not stated'}
Keywords: ${keywords || ''}

${NATIVE_ART_KNOWLEDGE}

Rules: describe only what the title, condition and seller-stated details above say. Do NOT state or imply who made it, which tribe or pueblo it comes from, its age, or that it is authentic, genuine or handmade, unless it appears in the details above, and then attribute it with "the seller states". No hype words. Return only the description text, no quotes, no labels.`;

        const seoResp = await fetch('https://api.anthropic.com/v1/messages', {
          method: 'POST',
          headers: { 'x-api-key': process.env.ANTHROPIC_API_KEY, 'anthropic-version': '2023-06-01', 'Content-Type': 'application/json' },
          body: JSON.stringify({ model: 'claude-haiku-4-5-20251001', max_tokens: 260, messages: [{ role: 'user', content: seoPrompt }] })
        });
        const seoData = await seoResp.json();
        const generated = seoData.content?.[0]?.text?.trim();
        if (generated && generated.length > 20) finalDescription = generated;
        console.log('[SEO] Auto-generated description for:', title.trim());
      } catch(seoErr) {
        console.warn('[SEO] Description generation failed, using original:', seoErr.message);
      }
    }

    const detectedBrand = detectBrand(title, keywords);
    db.prepare(`INSERT INTO listings (id,seller_name,seller_email,stripe_account_id,title,category,size,description,condition,price,shipping_estimate,weight_oz,photos,status,keywords,ccx_code,delivery_type,allows_pickup,community_id,brand) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,'pending_review',?,?,?,?,?,?)`)
      .run(id, seller_name.trim(), seller_email.trim(), stripeId, title.trim(), category || 'Other', size || '', finalDescription, condition || 'Good', priceInCents, shippingCents, weightOz, JSON.stringify(photos), keywords || '', validCcxCode, validDeliveryType, allowsPickup, validCommunityId, detectedBrand);
    db.prepare(`UPDATE listings SET maker_name=?, tribe_affiliation=?, maker_status='unverified', year_made=?, provenance=?, materials=?, dimensions=?, iaca_attested=1, iaca_attested_at=datetime('now') WHERE id=?`)
      .run((maker_name || '').trim() || null, (tribe_affiliation || '').trim() || null, (year_made || '').trim() || null, provenance.trim(), (materials || '').trim() || null, (dimensions || '').trim() || null, id);
    db.prepare('UPDATE listings SET record=? WHERE id=?').run(JSON.stringify(record), id);
    const claimFlags = flagClaims(title, finalDescription, provenance);
    if (claimFlags.length) db.prepare("UPDATE listings SET review_notes=? WHERE id=?").run(`Auto-flag: seller used unverifiable claim words: ${claimFlags.join(', ')}`, id);
    // Goes live only after a person approves it (see /admin/review-queue). No buyer alerts until then.
    await sendEmail(NOTIFY_EMAIL, `[Heirloom] Review needed: ${title}`, `Seller: ${seller_name} · ${seller_email}\nItem: ${title}\nPrice: $${priceInCents/100}\nMaker (seller-stated): ${maker_name || 'unknown'}\nProvenance: ${provenance.trim()}${claimFlags.length ? `\nFLAGGED WORDS: ${claimFlags.join(', ')}` : ''}\nReview: ${BASE_URL}/admin/review-queue?key=ADMIN_KEY`);
    const split = calculateSplit(priceInCents, shippingCents, validCcxCode);
    const label = getLabelTier(weightOz);
    res.json({ success: true, listingId: id, status: 'pending_review', message: 'Submitted for review. We check every listing before it goes live, usually within one business day.', split, label, ccx_code: validCcxCode });
  } catch(err) { console.error('Listing error:', err); res.status(500).json({ error: err.message }); }
});

app.get('/stats', (req, res) => {
  try {
    const listingCount  = db.prepare("SELECT COUNT(*) as n FROM listings WHERE status='approved'").get().n;
    const salesCount    = db.prepare("SELECT COUNT(*) as n FROM sales WHERE status NOT IN ('pending','cancelled')").get().n;
    const sellerCount   = db.prepare("SELECT COUNT(DISTINCT email) as n FROM seller_sessions WHERE used=1").get().n;
    const trailTotal    = db.prepare("SELECT SUM(trail_donation) as n FROM sales WHERE status NOT IN ('pending','cancelled')").get().n || 0;
    res.json({ listings: listingCount, sales: salesCount, sellers: sellerCount, trail_donated: trailTotal, donated: trailTotal });
  } catch(err) { res.status(500).json({ error: err.message }); }
});

app.get('/listings', (req, res) => {
  try {
    const { category, maxPrice, condition, q } = req.query;
    let listings = db.prepare(`
      SELECT l.*, c.name AS community_name, c.slug AS community_slug,
             c.logo_url AS community_logo, c.accent_color AS community_accent
      FROM listings l
      LEFT JOIN communities c ON l.community_id = c.id AND c.status='active'
      WHERE l.status='approved' ORDER BY l.created_at DESC
    `).all()
      .map(l => ({
        ...l,
        photos:            JSON.parse(l.photos || '[]'),
        price:             l.price / 100,
        shipping_estimate: (l.shipping_estimate || 0) / 100,
        split:             calculateSplit(l.price, l.shipping_estimate || 0),
        label:             getLabelTier(l.weight_oz),
        delivery_type:     l.delivery_type || 'ship',
        allows_pickup:     l.allows_pickup || 0,
        // Insured shipping: insurance fee in dollars, added to shipping at checkout
        insurance:          insuranceFeeFor(l.price) / 100,
        insured_value:      insuredValueFor(l.price) / 100,
        signature_required: needsSignature(l.price, l.category)
      }));
    if (category) listings = listings.filter(l => l.category === category);
    if (maxPrice)  listings = listings.filter(l => l.price <= parseFloat(maxPrice));
    if (condition) listings = listings.filter(l => l.condition === condition);
    if (q) {
      const terms = q.toLowerCase().split(/\s+/).filter(Boolean);
      listings = listings.filter(l => {
        const haystack = [l.title, l.description, l.keywords, l.brand, l.category, l.size, l.condition]
          .join(' ').toLowerCase();
        return terms.every(t => haystack.includes(t));
      });
    }
    res.json({ success: true, listings });
  } catch(err) { res.status(500).json({ error: err.message }); }
});

app.get('/listings/:id', (req, res) => {
  try {
    const listing = db.prepare("SELECT * FROM listings WHERE id=? AND status='approved'").get(req.params.id);
    if (!listing) return res.status(404).json({ error: 'Listing not found' });
    db.prepare("UPDATE listings SET view_count=view_count+1 WHERE id=?").run(req.params.id);
    const protection = shippingProtection(listing.price, listing.category);
    listing.insurance          = protection.insurance / 100;
    listing.insured_value      = protection.insured_value / 100;
    listing.signature_required = protection.signature_required;
    listing.photos            = JSON.parse(listing.photos || '[]');
    listing.price             = listing.price / 100;
    listing.shipping_estimate = (listing.shipping_estimate || 0) / 100;
    listing.split             = calculateSplit(listing.price * 100, listing.shipping_estimate * 100);
    listing.label             = getLabelTier(listing.weight_oz);
    res.json({ success: true, listing });
  } catch(err) { res.status(500).json({ error: err.message }); }
});

app.post('/listings/:id/view', (req, res) => {
  try { db.prepare("UPDATE listings SET view_count=view_count+1 WHERE id=?").run(req.params.id); res.json({ success: true }); }
  catch(err) { res.status(500).json({ error: err.message }); }
});

// ── ALERTS ───────────────────────────────────────────────────────────────────

app.post('/alerts/subscribe', async (req, res) => {
  try {
    const { email, category, maxPrice, condition } = req.body;
    const keywords = String(req.body.keywords || '').trim().slice(0, 120) || null;
    if (!email || !/^[^@\s]+@[^@\s]+\.[^@\s]+$/.test(String(email).trim())) return res.status(400).json({ error: 'A valid email is required' });
    const emailClean = email.toLowerCase().trim();
    const existing = db.prepare("SELECT id FROM listing_alerts WHERE email=? AND (category IS ? OR (category IS NULL AND ? IS NULL)) AND (keywords IS ? OR (keywords IS NULL AND ? IS NULL)) AND active=1").get(emailClean, category || null, category || null, keywords, keywords);
    if (existing) return res.json({ success: true, message: 'Alert already set up.' });
    if (db.prepare("SELECT COUNT(*) AS n FROM listing_alerts WHERE email=? AND active=1").get(emailClean).n >= 10) return res.status(400).json({ error: 'You have reached the limit of 10 alerts.' });
    const id = uuidv4(), unsubscribeToken = uuidv4();
    db.prepare("INSERT INTO listing_alerts (id,email,category,max_price,condition,keywords,unsubscribe_token) VALUES (?,?,?,?,?,?,?)").run(id, emailClean, category || null, maxPrice ? Math.round(parseFloat(maxPrice) * 100) : null, condition || null, keywords, unsubscribeToken);
    await sendEmail(email, 'Your Heirloom alert is set', emailTemplate('Alert confirmed',
      `<p style="font-size:15px;color:#1A1A14;line-height:1.7;margin:0 0 16px;">You're all set. We'll email you as soon as a matching piece is listed.</p>
       <div style="background:#E8E0D0;padding:14px 18px;margin-bottom:20px;">
         ${keywords ? `<p style="font-size:14px;color:#1A1A14;margin:0 0 4px;"><strong>Looking for:</strong> ${escH(keywords)}</p>` : ''}
         <p style="font-size:14px;color:#1A1A14;margin:0 0 4px;"><strong>Category:</strong> ${escH(category || 'All')}</p>
         ${maxPrice ? `<p style="font-size:14px;color:#1A1A14;margin:0 0 4px;"><strong>Max price:</strong> $${maxPrice}</p>` : ''}
         ${condition ? `<p style="font-size:14px;color:#1A1A14;margin:0;"><strong>Condition:</strong> ${condition}</p>` : ''}
       </div>
       <a href="${BASE_URL}/marketplace" style="display:inline-block;background:#C8613F;color:white;padding:14px 28px;font-size:14px;font-weight:600;text-decoration:none;">Browse Heirloom →</a>
       <p style="font-size:11px;color:#aaa;margin:20px 0 0;"><a href="${BASE_URL}/alerts/unsubscribe?token=${unsubscribeToken}" style="color:#aaa;">Stop these alerts</a></p>`
    ));
    res.json({ success: true, message: "Alert set. We'll email you when a matching piece is listed." });
  } catch(err) { res.status(500).json({ error: err.message }); }
});

app.get('/alerts/unsubscribe', (req, res) => {
  try {
    const { token } = req.query;
    if (!token) return res.status(400).json({ error: 'Token required' });
    db.prepare("UPDATE listing_alerts SET active=0 WHERE unsubscribe_token=?").run(token);
    res.setHeader('Content-Type', 'text/html');
    res.send(`<!doctype html><meta name="viewport" content="width=device-width,initial-scale=1"><meta name="robots" content="noindex"><title>Unsubscribed</title><body style="margin:0;background:#2A2724;color:#EDE6D8;font-family:Georgia,serif;text-align:center;padding:80px 24px"><h1 style="font-weight:400;letter-spacing:.05em">You're unsubscribed</h1><p>You won't get these alerts anymore.</p><p><a href="/marketplace" style="color:#CDB68B">Back to the collection</a></p></body>`);
  } catch(err) { res.status(500).json({ error: err.message }); }
});

// ── CHECKOUT ─────────────────────────────────────────────────────────────────
// Confirmed working pattern: application_fee_amount + transfer_data: {destination}
// DO NOT add amount to transfer_data — scopes the PI to connected account and breaks confirmCardPayment
app.post('/checkout', async (req, res) => {
  try {
    const { listingId, buyerEmail, deliveryType, buyerName, buyerStreet1, buyerCity, buyerState, buyerZip, useWalletCredits, buyerSessionToken } = req.body;
    const listing = db.prepare("SELECT * FROM listings WHERE id=? AND status='approved'").get(listingId);
    if (!listing) return res.status(404).json({ error: 'Listing not found or no longer available' });

    // Buyer chooses ship vs pickup (if seller allows); validate the choice
    const buyerWantsPickup = deliveryType === 'local_pickup' && listing.allows_pickup;
    const resolvedDeliveryType = buyerWantsPickup ? 'local_pickup' : 'ship';
    const shippingCents = buyerWantsPickup ? 0 : (listing.shipping_estimate || 0);
    const sellerSession = db.prepare("SELECT seller_tier, account_type, extra_donation_pct, donation_recipient FROM seller_sessions WHERE email=? ORDER BY created_at DESC LIMIT 1").get(listing.seller_email);
    const split         = calculateSplit(listing.price, shippingCents, listing.ccx_code, sellerSession?.account_type || 'individual', effectiveSellerTier(listing.seller_email, sellerSession?.account_type || 'individual', sellerSession?.seller_tier));
    // Insured shipping: shipped sales are insured for the sale price. The buyer pays the
    // insurance at cost; Heirloom keeps that amount (below) because Heirloom buys the insured label.
    const protection     = shippingProtection(listing.price, listing.category);
    const insuranceCents = buyerWantsPickup ? 0 : protection.insurance;
    const insuredValue   = buyerWantsPickup ? 0 : protection.insured_value;
    const signatureReq   = buyerWantsPickup ? 0 : (protection.signature_required ? 1 : 0);
    const totalCharge   = listing.price + shippingCents + insuranceCents;
    const labelInfo     = getLabelTier(listing.weight_oz);

    // Wallet credits: buyer can apply their Heirloom wallet with 1.10x buying power
    let walletCreditApplied = 0;
    let buyerWalletEmail = null;
    if (useWalletCredits && buyerSessionToken) {
      const buyerSess = db.prepare("SELECT * FROM seller_sessions WHERE token=? AND role='buyer' AND used=1").get(buyerSessionToken);
      if (buyerSess && new Date(buyerSess.expires_at) > new Date()) {
        const walletRow = db.prepare("SELECT SUM(amount) as bal FROM seller_wallet_events WHERE seller_email=?").get(buyerSess.email);
        const walletBalance = Math.max(0, walletRow?.bal || 0);
        const walletBuyingPower = Math.round(walletBalance * 1.10); // 1.10x buying power bonus
        // Apply up to the full charge amount
        walletCreditApplied = Math.min(walletBuyingPower, totalCharge);
        buyerWalletEmail = buyerSess.email;
      }
    }
    const chargeAfterWallet = Math.max(50, totalCharge - walletCreditApplied); // Stripe minimum $0.50

    const piParams = {
      amount:               chargeAfterWallet,
      currency:             'usd',
      receipt_email:        buyerEmail,
      payment_method_types: ['card'],
      metadata: {
        listingId:          listing.id,
        listingTitle:       listing.title,
        sellerEmail:        listing.seller_email,
        deliveryType:       resolvedDeliveryType,
        labelTier:          labelInfo.tier,
        shippingCents:      shippingCents,
        insuranceCents:     insuranceCents,
        insuredValue:       insuredValue,
        signatureRequired:  signatureReq,
        walletCreditApplied: walletCreditApplied,
        buyerWalletEmail:    buyerWalletEmail || ''
      }
    };

    // Hold the purchase until the seller has finished payouts (and a ship-from address, for portal sellers).
    {
      const sess = db.prepare("SELECT stripe_account_id, ship_street1 FROM seller_sessions WHERE email=? AND used=1 ORDER BY created_at DESC").all(listing.seller_email);
      const hasAcct = x => x && String(x).startsWith('acct_');
      const sid = hasAcct(listing.stripe_account_id) ? listing.stripe_account_id : (sess.find(r => hasAcct(r.stripe_account_id)) || {}).stripe_account_id;
      if (!hasAcct(sid) || (sess.length && !sess.some(r => r.ship_street1))) {
        return res.status(409).json({ error: 'This piece is almost ready. The seller is finishing setup, so it cannot be purchased just yet. Please check back soon.' });
      }
      if (sid !== listing.stripe_account_id) { listing.stripe_account_id = sid; db.prepare('UPDATE listings SET stripe_account_id=? WHERE id=?').run(sid, listing.id); }
    }
    const hasStripeAccount = listing.stripe_account_id &&
      listing.stripe_account_id.trim() !== '' &&
      listing.stripe_account_id.startsWith('acct_');

    if (hasStripeAccount) {
      // platform keeps 15% of item price (13% Heirloom + 2% CCX fund if applicable)
      // The insurance the buyer paid stays with Heirloom, which pays the insurer when the label is bought.
      const appFee = Math.round(split.platformFee * 100) + insuranceCents;
      piParams.application_fee_amount = Math.min(Math.max(appFee, 0), chargeAfterWallet); // Stripe rejects a fee above the charge
      piParams.transfer_data = { destination: listing.stripe_account_id };
    }

    const paymentIntent = await stripe.paymentIntents.create(piParams);

    const saleId = uuidv4();
    const payoutAfter = new Date(Date.now() + 7 * 24 * 60 * 60 * 1000).toISOString(); // 7 days from purchase; updated to delivery+48h when carrier confirms
    const trailDonation = Math.round(split.platformFee * 100 * 0.10); // 10% of Heirloom's fee → NACF
    // Seller voluntary donation: extra_donation_pct% of their gross payout, capped 0–30%
    const extraDonationPct  = Math.min(30, Math.max(0, sellerSession?.extra_donation_pct || 0));
    const sellerDonation    = extraDonationPct > 0 ? Math.round(listing.price * (extraDonationPct / 100)) : 0;
    const sellerNetAfterDon = Math.round(split.sellerNet * 100) - sellerDonation;
    const donationRecipient = sellerSession?.donation_recipient || null;
    db.prepare(`INSERT INTO sales (id,listing_id,buyer_email,buyer_name,buyer_street1,buyer_city,buyer_state,buyer_zip,payment_intent_id,amount,seller_payout,platform_payout,delivery_type,label_tier,ccx_code,ccx_fund,payout_after,trail_donation,seller_donation,donation_recipient,shipping_charged,insurance_charged,insured_value,signature_required) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)`)
      .run(saleId, listingId, buyerEmail,
        buyerName || '', buyerStreet1 || '', buyerCity || '', buyerState || '', buyerZip || '',
        paymentIntent.id, listing.price,
        sellerNetAfterDon,
        Math.round(split.platformFee * 100),
        resolvedDeliveryType,
        labelInfo.tier,
        listing.ccx_code || null,
        Math.round((split.ccxFund || 0) * 100),
        payoutAfter,
        trailDonation,
        sellerDonation,
        donationRecipient,
        shippingCents,
        insuranceCents,
        insuredValue,
        signatureReq
      );

    // If wallet credits applied, deduct from buyer's wallet immediately (pending confirmation via webhook)
    if (walletCreditApplied > 0 && buyerWalletEmail) {
      const walletDeductAmount = Math.round(walletCreditApplied / 1.10); // buying power → actual wallet balance
      db.prepare("INSERT INTO seller_wallet_events (id,seller_email,sale_id,amount,type,description) VALUES (?,?,?,?,?,?)")
        .run(uuidv4(), buyerWalletEmail, saleId, -walletDeductAmount, 'wallet_pending_purchase', `Wallet credit pending: PI ${paymentIntent.id}`);
    }

    res.json({
      success:        true,
      clientSecret:   paymentIntent.client_secret,
      publishableKey: process.env.STRIPE_PUBLISHABLE_KEY,
      listing: {
        title:  listing.title,
        price:  listing.price / 100,
        photos: JSON.parse(listing.photos || '[]')
      },
      split: {
        seller:      split.sellerNet,
        platform:    split.platformNet,
        sellerPct:   split.sellerPct,
        platformPct: split.platformPct
      },
      label:              labelInfo,
      deliveryType:       resolvedDeliveryType,
      charges: {
        item:              listing.price / 100,
        shipping:          shippingCents / 100,
        insurance:         insuranceCents / 100,
        insuredShipping:   (shippingCents + insuranceCents) / 100,
        insuredValue:      insuredValue / 100,
        signatureRequired: !!signatureReq,
        total:             totalCharge / 100
      },
      walletCreditApplied,
      chargeAfterWallet
    });
  } catch(err) { console.error('Checkout error:', err); res.status(500).json({ error: err.message }); }
});

// ── OFFERS ───────────────────────────────────────────────────────────────────

app.post('/offers', async (req, res) => {
  try {
    const { listingId, buyerName, buyerEmail, amount, message } = req.body;
    if (!listingId || !buyerEmail || !amount) return res.status(400).json({ error: 'Missing required fields' });
    const listing = db.prepare("SELECT * FROM listings WHERE id=? AND status='approved'").get(listingId);
    if (!listing) return res.status(404).json({ error: 'Listing not found' });
    const amountCents = Math.round(parseFloat(amount) * 100);
    if (amountCents < 100) return res.status(400).json({ error: 'Minimum offer is $1.00' });
    const id = uuidv4();
    db.prepare("INSERT INTO offers (id,listing_id,buyer_name,buyer_email,amount,message) VALUES (?,?,?,?,?,?)").run(id, listingId, buyerName || buyerEmail, buyerEmail, amountCents, message || '');
    await sendEmail(listing.seller_email, `New offer on your ${listing.title}`, emailTemplate('You Have a New Offer',
      `<p style="font-size:15px;color:#1A1A14;margin:0 0 16px;">Hi ${listing.seller_name}, <strong>${buyerName || buyerEmail}</strong> made an offer on <strong>${listing.title}</strong>.</p>
       <div style="background:#E8E0D0;padding:16px 20px;margin-bottom:20px;">
         <p style="font-size:13px;color:#888;margin:0 0 4px;">Listed price</p>
         <p style="font-size:24px;font-weight:700;color:#1A1A14;margin:0 0 12px;">$${(listing.price/100).toFixed(0)}</p>
         <p style="font-size:13px;color:#888;margin:0 0 4px;">Offer</p>
         <p style="font-size:24px;font-weight:700;color:#C8613F;margin:0;">$${parseFloat(amount).toFixed(2)}</p>
         ${message ? `<p style="font-size:13px;color:#555;margin:12px 0 0;font-style:italic;">"${message}"</p>` : ''}
       </div>
       <a href="${BASE_URL}/seller-portal" style="display:inline-block;background:#C8613F;color:white;padding:14px 28px;font-size:14px;font-weight:600;text-decoration:none;">Respond in Portal →</a>`
    ));
    await sendEmail(NOTIFY_EMAIL, `[Heirloom] New offer on ${listing.title}`, `Offer: $${amount} from ${buyerEmail}`);
    res.json({ success: true, offerId: id });
  } catch(err) { res.status(500).json({ error: err.message }); }
});

app.post('/offers/:id/respond', async (req, res) => {
  try {
    const { token, action, counterAmount, counterMessage } = req.body;
    const session = db.prepare("SELECT * FROM seller_sessions WHERE token=? AND used=1").get(token);
    if (!session) return res.status(401).json({ error: 'Invalid session' });
    const offer = db.prepare("SELECT o.*, l.title, l.seller_email, l.seller_name, l.price as list_price FROM offers o JOIN listings l ON o.listing_id=l.id WHERE o.id=?").get(req.params.id);
    if (!offer) return res.status(404).json({ error: 'Offer not found' });
    if (offer.seller_email !== session.email) return res.status(403).json({ error: 'Unauthorized' });
    if (action === 'accept') {
      db.prepare("UPDATE offers SET status='accepted', updated_at=datetime('now') WHERE id=?").run(offer.id);
      await sendEmail(offer.buyer_email, `Your offer on ${offer.title} was accepted!`, emailTemplate('Offer Accepted 🎉',
        `<p style="font-size:15px;color:#1A1A14;margin:0 0 16px;">Your offer of <strong>$${(offer.amount/100).toFixed(2)}</strong> on <strong>${offer.title}</strong> was accepted.</p>
         <a href="${BASE_URL}/shop" style="display:inline-block;background:#C8613F;color:white;padding:14px 28px;font-size:14px;font-weight:600;text-decoration:none;">Complete Purchase →</a>`
      ));
    } else if (action === 'counter') {
      if (!counterAmount) return res.status(400).json({ error: 'Counter amount required' });
      db.prepare("UPDATE offers SET status='countered', counter_amount=?, counter_message=?, updated_at=datetime('now') WHERE id=?").run(Math.round(parseFloat(counterAmount) * 100), counterMessage || '', offer.id);
      await sendEmail(offer.buyer_email, `Counter offer on ${offer.title}`, emailTemplate('Counter Offer Received',
        `<p style="font-size:15px;color:#1A1A14;margin:0 0 16px;">The seller countered your offer on <strong>${offer.title}</strong>.</p>
         <div style="background:#E8E0D0;padding:16px 20px;margin-bottom:20px;">
           <p style="font-size:13px;color:#888;margin:0 0 4px;">Your offer</p>
           <p style="font-size:20px;font-weight:700;color:#555;margin:0 0 12px;">$${(offer.amount/100).toFixed(2)}</p>
           <p style="font-size:13px;color:#888;margin:0 0 4px;">Counter offer</p>
           <p style="font-size:24px;font-weight:700;color:#C8613F;margin:0;">$${parseFloat(counterAmount).toFixed(2)}</p>
           ${counterMessage ? `<p style="font-size:13px;color:#555;margin:12px 0 0;font-style:italic;">"${counterMessage}"</p>` : ''}
         </div>
         <a href="${BASE_URL}/shop" style="display:inline-block;background:#C8613F;color:white;padding:14px 28px;font-size:14px;font-weight:600;text-decoration:none;">View Listing →</a>`
      ));
    } else if (action === 'decline') {
      db.prepare("UPDATE offers SET status='declined', updated_at=datetime('now') WHERE id=?").run(offer.id);
      await sendEmail(offer.buyer_email, `Update on your offer for ${offer.title}`, emailTemplate('Offer Update',
        `<p style="font-size:15px;color:#1A1A14;margin:0 0 20px;">The seller declined your offer on <strong>${offer.title}</strong>.</p>
         <a href="${BASE_URL}/shop" style="display:inline-block;background:#C8613F;color:white;padding:14px 28px;font-size:14px;font-weight:600;text-decoration:none;">Browse Heirloom →</a>`
      ));
    }
    res.json({ success: true });
  } catch(err) { res.status(500).json({ error: err.message }); }
});

// ── MESSAGES ─────────────────────────────────────────────────────────────────

app.post('/messages', async (req, res) => {
  try {
    const { listingId, offerId, fromEmail, fromName, fromRole, body } = req.body;
    if (!listingId || !fromEmail || !body) return res.status(400).json({ error: 'Missing required fields' });
    const listing = db.prepare("SELECT * FROM listings WHERE id=?").get(listingId);
    if (!listing) return res.status(404).json({ error: 'Listing not found' });
    const id = uuidv4();
    db.prepare("INSERT INTO messages (id,listing_id,offer_id,from_email,from_name,from_role,body) VALUES (?,?,?,?,?,?,?)").run(id, listingId, offerId || null, fromEmail, fromName || fromEmail, fromRole || 'buyer', body);
    if (fromRole === 'buyer') {
      await sendEmail(listing.seller_email, `New message about ${listing.title}`, emailTemplate('New Message',
        `<p style="font-size:15px;color:#1A1A14;margin:0 0 16px;"><strong>${fromName || fromEmail}</strong> asked about <strong>${listing.title}</strong>:</p>
         <div style="background:#E8E0D0;padding:16px 20px;margin-bottom:20px;border-left:3px solid #C8613F;">
           <p style="font-size:15px;color:#1A1A14;margin:0;">"${body}"</p>
         </div>
         <a href="${BASE_URL}/seller-portal" style="display:inline-block;background:#C8613F;color:white;padding:14px 28px;font-size:14px;font-weight:600;text-decoration:none;">Reply in Portal →</a>`
      ));
      await sendEmail(NOTIFY_EMAIL, `[Heirloom] Message on ${listing.title}`, `From: ${fromEmail}\n${body}`);
    } else {
      const buyerMsg = db.prepare("SELECT from_email FROM messages WHERE listing_id=? AND from_role='buyer' ORDER BY created_at ASC LIMIT 1").get(listingId);
      if (buyerMsg) await sendEmail(buyerMsg.from_email, `Reply about ${listing.title}`, emailTemplate('Message from Seller',
        `<p style="font-size:15px;color:#1A1A14;margin:0 0 16px;">The seller replied about <strong>${listing.title}</strong>:</p>
         <div style="background:#E8E0D0;padding:16px 20px;margin-bottom:20px;border-left:3px solid #1A1A14;">
           <p style="font-size:15px;color:#1A1A14;margin:0;">"${body}"</p>
         </div>
         <a href="${BASE_URL}/shop" style="display:inline-block;background:#C8613F;color:white;padding:14px 28px;font-size:14px;font-weight:600;text-decoration:none;">View Listing →</a>`
      ));
    }
    res.json({ success: true, messageId: id });
  } catch(err) { res.status(500).json({ error: err.message }); }
});

app.get('/messages/:listingId', (req, res) => {
  try { res.json({ success: true, messages: db.prepare("SELECT * FROM messages WHERE listing_id=? ORDER BY created_at ASC").all(req.params.listingId) }); }
  catch(err) { res.status(500).json({ error: err.message }); }
});

// Reply to a message thread (seller) — POST /messages/:id/reply {token, body}
app.post('/messages/:id/reply', async (req, res) => {
  try {
    const { token, body } = req.body;
    if (!token || !body) return res.status(400).json({ error: 'token and body required' });
    const session = db.prepare("SELECT * FROM seller_sessions WHERE token=? AND used=1").get(token);
    if (!session) return res.status(401).json({ error: 'Invalid session' });
    const orig = db.prepare("SELECT * FROM messages WHERE id=?").get(req.params.id);
    if (!orig) return res.status(404).json({ error: 'Message not found' });
    const listing = db.prepare("SELECT * FROM listings WHERE id=?").get(orig.listing_id);
    if (!listing || listing.seller_email !== session.email) return res.status(403).json({ error: 'Unauthorized' });
    const id = uuidv4();
    db.prepare("INSERT INTO messages (id,listing_id,offer_id,from_email,from_name,from_role,body) VALUES (?,?,?,?,?,?,?)").run(id, orig.listing_id, orig.offer_id || null, session.email, session.email, 'seller', body);
    const buyerMsg = db.prepare("SELECT from_email FROM messages WHERE listing_id=? AND from_role='buyer' ORDER BY created_at ASC LIMIT 1").get(orig.listing_id);
    if (buyerMsg) await sendEmail(buyerMsg.from_email, `Reply about ${listing.title}`, emailTemplate('Message from Seller',
      `<p style="font-size:15px;color:#1A1A14;margin:0 0 16px;">The seller replied about <strong>${listing.title}</strong>:</p>
       <div style="background:#E8E0D0;padding:16px 20px;margin-bottom:20px;border-left:3px solid #1A1A14;">
         <p style="font-size:15px;color:#1A1A14;margin:0;">"${body}"</p>
       </div>
       <a href="${BASE_URL}/shop" style="display:inline-block;background:#C8613F;color:white;padding:14px 28px;font-size:14px;font-weight:600;text-decoration:none;">View Listing →</a>`
    ));
    res.json({ success: true, messageId: id });
  } catch(err) { res.status(500).json({ error: err.message }); }
});

// Delete listing (seller) — DELETE /listings/:id with {token} in body
// Note: fetch DELETE with a JSON body is supported; we also accept a query param fallback
app.delete('/listings/:id', async (req, res) => {
  try {
    const token = (req.body && req.body.token) || req.query.token;
    if (!token) return res.status(400).json({ error: 'token required' });
    const session = db.prepare("SELECT * FROM seller_sessions WHERE token=? AND used=1").get(token);
    if (!session) return res.status(401).json({ error: 'Invalid session' });
    const listing = db.prepare("SELECT * FROM listings WHERE id=?").get(req.params.id);
    if (!listing) return res.status(404).json({ error: 'Listing not found' });
    if (listing.seller_email !== session.email) return res.status(403).json({ error: 'Unauthorized' });
    db.prepare("UPDATE listings SET status='deleted' WHERE id=?").run(req.params.id);
    res.json({ success: true });
  } catch(err) { res.status(500).json({ error: err.message }); }
});

app.patch('/listings/:id', (req, res) => {
  try {
    const token = (req.body && req.body.token) || req.query.token;
    if (!token) return res.status(400).json({ error: 'token required' });
    const session = db.prepare("SELECT * FROM seller_sessions WHERE token=? AND used=1").get(token);
    if (!session) return res.status(401).json({ error: 'Invalid session' });
    const listing = db.prepare("SELECT * FROM listings WHERE id=?").get(req.params.id);
    if (!listing) return res.status(404).json({ error: 'Listing not found' });
    if (listing.seller_email !== session.email) return res.status(403).json({ error: 'Unauthorized' });
    const { price, category, size, keywords, status, title, description } = req.body;
    if (price !== undefined && (isNaN(price) || Number(price) < 1)) return res.status(400).json({ error: 'Invalid price' });
    if (price !== undefined) db.prepare("UPDATE listings SET price=? WHERE id=?").run(Math.round(Number(price) * 100), req.params.id);
    if (category !== undefined) db.prepare("UPDATE listings SET category=? WHERE id=?").run(category, req.params.id);
    if (size !== undefined) db.prepare("UPDATE listings SET size=? WHERE id=?").run(size, req.params.id);
    if (keywords !== undefined) db.prepare("UPDATE listings SET keywords=? WHERE id=?").run(keywords, req.params.id);
    if (title !== undefined && title.trim()) db.prepare("UPDATE listings SET title=? WHERE id=?").run(title.trim(), req.params.id);
    {
      const { dimensions, materials, condition, year_made } = req.body;
      const bad = screenProhibited(title, description, dimensions, materials);
      if (bad) return res.status(400).json({ error: bad });
      if (description !== undefined) db.prepare("UPDATE listings SET description=? WHERE id=?").run(String(description).slice(0, 4000), req.params.id);
      if (dimensions !== undefined) db.prepare("UPDATE listings SET dimensions=? WHERE id=?").run(String(dimensions).trim().slice(0, 120), req.params.id);
      if (materials !== undefined) db.prepare("UPDATE listings SET materials=? WHERE id=?").run(String(materials).trim().slice(0, 200), req.params.id);
      if (condition !== undefined && String(condition).trim()) db.prepare("UPDATE listings SET condition=? WHERE id=?").run(String(condition).trim().slice(0, 60), req.params.id);
      if (year_made !== undefined) db.prepare("UPDATE listings SET year_made=? WHERE id=?").run(String(year_made).trim().slice(0, 60), req.params.id);
    }
    // Allow seller to mark as sold (sold elsewhere) or reactivate (approved)
    if (status !== undefined && ['sold','approved','expired'].includes(status)) {
      let extra = '';
      if (status === 'sold') extra = ", sold_at=datetime('now')";
      if (status === 'approved') {
        // Reactivating: reset sold_at and lifecycle clock so 30-day window restarts
        extra = ", sold_at=NULL, created_at=datetime('now'), reminded_at=NULL, final_warned_at=NULL";
      }
      db.prepare(`UPDATE listings SET status=?${extra} WHERE id=?`).run(status, req.params.id);
    }
    res.json({ success: true });
  } catch(err) { res.status(500).json({ error: err.message }); }
});

// ── PACK AND SHIP ────────────────────────────────────────────────────────────
// The seller confirms the packing requirements, uploads photos of the packed box and gives
// the packed weight and box size. Only then is the insured label bought and released.
// multipart/form-data: token, confirm=1, weight_lb, length, width, height, photos[] (2 to 6 images)
app.post('/seller/sales/:id/ship', uploadLimiter, upload.array('photos', 6), async (req, res) => {
  const cleanup = () => (req.files || []).forEach(f => fs.unlink(f.path, () => {}));
  try {
    const token = req.headers['x-session-token'] || req.body.token;
    if (!token) { cleanup(); return res.status(401).json({ error: 'Token required' }); }
    const session = db.prepare("SELECT * FROM seller_sessions WHERE token=? AND used=1").get(token);
    if (!session || session.role !== 'seller' || new Date(session.expires_at) < new Date()) { cleanup(); return res.status(401).json({ error: 'Session expired. Sign in again.' }); }

    const sale = db.prepare("SELECT * FROM sales WHERE id=?").get(req.params.id);
    const listing = sale ? db.prepare("SELECT * FROM listings WHERE id=?").get(sale.listing_id) : null;
    if (!sale || !listing) { cleanup(); return res.status(404).json({ error: 'Sale not found' }); }
    if (listing.seller_email !== session.email) { cleanup(); return res.status(403).json({ error: 'Unauthorized' }); }
    if ((sale.delivery_type || 'ship') !== 'ship') { cleanup(); return res.status(400).json({ error: 'This sale is not being shipped.' }); }
    if (sale.label_url) { cleanup(); return res.json({ success: true, labelUrl: sale.label_url, trackingNumber: sale.tracking_number, alreadyIssued: true }); }
    if (sale.status !== 'pending_shipment') { cleanup(); return res.status(400).json({ error: 'This sale is not awaiting shipment.' }); }
    if (sale.buyer_flagged) { cleanup(); return res.status(400).json({ error: 'This sale is on hold. We will be in touch.' }); }

    let saved = [];
    try { saved = JSON.parse(sale.packing_photos || '[]'); } catch (e) { saved = []; }
    const newPhotos = (req.files || []).map(f => '/uploads/' + f.filename);
    const photos = newPhotos.length ? newPhotos : saved;
    if (photos.length < 2) { cleanup(); return res.status(400).json({ error: 'Two photos are required: the piece in its box with the cushioning visible, and the sealed box.' }); }
    if (!(req.body.confirm === '1' || req.body.confirm === 'true' || req.body.confirm === 'on')) { cleanup(); return res.status(400).json({ error: 'Confirm that the piece is packed to the requirements.' }); }

    const weightLb = parseFloat(req.body.weight_lb);
    const dims = { length: parseFloat(req.body.length), width: parseFloat(req.body.width), height: parseFloat(req.body.height) };
    if (!(weightLb > 0 && weightLb <= 70)) { cleanup(); return res.status(400).json({ error: 'Enter the packed weight in pounds (up to 70).' }); }
    if (![dims.length, dims.width, dims.height].every(n => n > 0 && n <= 108)) { cleanup(); return res.status(400).json({ error: 'Enter the outer box length, width and height in inches.' }); }

    db.prepare("UPDATE sales SET packing_photos=?, packing_confirmed_at=datetime('now'), packed_weight_oz=?, packed_dims=? WHERE id=?")
      .run(JSON.stringify(photos), Math.ceil(weightLb * 16), JSON.stringify(dims), sale.id);
    const fresh = db.prepare("SELECT * FROM sales WHERE id=?").get(sale.id);

    if (!SHIPPO_API_KEY) {
      await sendEmail(NOTIFY_EMAIL, `[Heirloom] Label needed — sale ${sale.id}`, `Packing photos are in for "${listing.title}" but Shippo is not configured. Create the label manually.`).catch(()=>{});
      return res.status(503).json({ error: 'Your photos are saved. We could not create the label automatically, so we will email it to you shortly.' });
    }
    try {
      const label = await generateLabelForSale(fresh, listing);
      await sendEmail(NOTIFY_EMAIL, `[Heirloom] Label released: ${listing.title}`,
        `Sale ID: ${sale.id}\nSeller: ${listing.seller_email}\nTracking: ${label.trackingNumber}\nInsured: $${(fresh.insured_value/100).toFixed(2)} (insurer charged $${label.insuranceCost}, buyer paid $${((fresh.insurance_charged||0)/100).toFixed(2)})\nSignature: ${label.signature ? 'yes' : 'no'}\nPacked: ${weightLb} lb, ${dims.length} x ${dims.width} x ${dims.height} in\nPacking photos:\n${photos.map(p => BASE_URL + p).join('\n')}`
      ).catch(()=>{});
      res.json({ success: true, labelUrl: label.labelUrl, trackingNumber: label.trackingNumber, insured: label.insured, signature: label.signature });
    } catch (labelErr) {
      console.error('[ship] label error:', labelErr.message);
      await sendEmail(NOTIFY_EMAIL, `[Heirloom] Label FAILED — sale ${sale.id}`,
        `Sale ID: ${sale.id}\nListing: ${listing.title}\nSeller: ${listing.seller_email}\nBuyer: ${sale.buyer_email}\n\nReason: ${labelErr.message}\n\nPacking photos are saved:\n${photos.map(p => BASE_URL + p).join('\n')}\n\nRetry: POST /admin/retry-label {adminKey, saleId: "${sale.id}"}`
      ).catch(()=>{});
      res.status(502).json({ error: 'Your photos are saved. We could not create the label automatically, so we will email it to you shortly.' });
    }
  } catch (err) { console.error('[ship] error:', err); res.status(500).json({ error: err.message }); }
});

// ── SHIPPO TRACKING WEBHOOK ───────────────────────────────────────────────────
// Shippo fires track_updated when carrier status changes.
// Register this URL in Shippo dashboard: https://heirloomtrades.com/webhooks/shippo
// Event type: track_updated
// No signature secret needed — Shippo uses HMAC only on newer webhook versions;
// we validate by looking up the tracker_id in our own DB.

app.post('/webhooks/shippo', express.json(), async (req, res) => {
  try {
    const event = req.body;
    // Shippo sends: { event: 'track_updated', data: { tracking_status: { status }, object_id, tracking_number } }
    if (event.event !== 'track_updated') return res.json({ received: true });

    const data = event.data || {};
    const trackerId = data.object_id;
    const status = data.tracking_status?.status; // DELIVERED, TRANSIT, UNKNOWN, etc.

    if (!trackerId || status !== 'DELIVERED') return res.json({ received: true });

    // Find the sale with this tracker
    const sale = db.prepare("SELECT s.*, l.stripe_account_id, l.title FROM sales s JOIN listings l ON s.listing_id=l.id WHERE s.shippo_tracker_id=?").get(trackerId);
    if (!sale) {
      console.warn(`[Shippo webhook] No sale found for tracker ${trackerId}`);
      return res.json({ received: true });
    }

    if (sale.status === 'paid_out' || sale.delivered_at) {
      return res.json({ received: true }); // already processed
    }

    const deliveredAt = new Date().toISOString();
    const payoutAfter = new Date(Date.now() + 72 * 60 * 60 * 1000).toISOString(); // 72-hour buyer window

    db.prepare("UPDATE sales SET status='delivered', delivered_at=?, payout_after=? WHERE id=?")
      .run(deliveredAt, payoutAfter, sale.id);

    console.log(`[Shippo] Delivery confirmed for sale ${sale.id} (${sale.title}). Payout releases at ${payoutAfter}`);

    // Notify buyer — let them know it arrived and they have 48h to flag issues
    const flagUrl = `${process.env.SITE_URL || 'https://heirloomtrades.com'}/flag-purchase?sale=${sale.id}&email=${encodeURIComponent(sale.buyer_email)}`;
    const deadline = new Date(payoutAfter).toLocaleDateString('en-US', { weekday: 'long', month: 'long', day: 'numeric', hour: 'numeric', minute: '2-digit', timeZoneName: 'short' });
    await sendEmail(sale.buyer_email, `Your order has been delivered: ${sale.title}`, emailTemplate('Your Item Arrived 📦',
      `<p style="font-size:15px;color:#1A1A14;margin:0 0 16px;">Your <strong>${sale.title}</strong> has been marked as delivered.</p>
       <div style="background:#EBF4EF;border:1px solid #1D5C3A;padding:16px 20px;margin-bottom:20px;">
         <p style="font-size:14px;font-weight:700;color:#1D5C3A;margin:0 0 8px;">🛡️ You have 72 hours to flag any issues</p>
         <p style="font-size:13px;color:#333;margin:0 0 8px;">Item not as described? Damaged? Flag it before <strong>${deadline}</strong> and we'll step in before any money moves.</p>
         <p style="font-size:13px;color:#333;margin:0 0 8px;">Photograph the box before you open it. If anything is damaged, keep the box and every bit of packing material. The insurance claim needs them.</p>
         <a href="${flagUrl}" style="display:inline-block;background:#1D5C3A;color:white;padding:10px 20px;font-size:13px;font-weight:600;text-decoration:none;">Report a Problem →</a>
       </div>
       <p style="font-size:12px;color:#888;margin:0;">No issues? No action needed — the seller is paid out automatically after ${deadline}.</p>`
    )).catch(e => console.warn('[Shippo webhook] buyer email failed:', e.message));

    res.json({ received: true });
  } catch(err) {
    console.error('[Shippo webhook] error:', err.message);
    res.status(500).json({ error: err.message });
  }
});

// ── WEBHOOK ───────────────────────────────────────────────────────────────────

app.post('/webhook', async (req, res) => {
  const sig = req.headers['stripe-signature'];
  let event;
  try { event = stripe.webhooks.constructEvent(req.body, sig, process.env.STRIPE_WEBHOOK_SECRET); }
  catch(err) { return res.status(400).send('Webhook error: ' + err.message); }

  // Stripe Connect onboarding complete — flip stripe_status to stripe_active
  if (event.type === 'account.updated') {
    const acct = event.data.object;
    if (acct.charges_enabled && acct.payouts_enabled) {
      const stripeId = acct.id;
      // Update whichever entity owns this Stripe account
      db.prepare(`UPDATE shop_accounts SET stripe_status='stripe_active' WHERE stripe_account_id=?`).run(stripeId);
      db.prepare(`UPDATE pro_consign_athletes SET stripe_status='stripe_active' WHERE stripe_account_id=?`).run(stripeId);
      db.prepare(`UPDATE ccx_teams SET stripe_status='stripe_active' WHERE stripe_account_id=?`).run(stripeId);
      console.log(`[stripe] account ${stripeId} fully onboarded → stripe_active`);
    }
    return res.json({ received: true });
  }

  if (event.type === 'payment_intent.succeeded') {
    const pi        = event.data.object;
    const listingId = pi.metadata.listingId;

    db.prepare("UPDATE listings SET status='sold', sold_at=datetime('now') WHERE id=?").run(listingId);
    db.prepare("UPDATE sales SET status='pending_shipment' WHERE payment_intent_id=?").run(pi.id);

    // CCX fund credit — if listing had a ccx_code, credit the team fund
    const saleForCcx = db.prepare("SELECT ccx_code, ccx_fund, seller_payout FROM sales WHERE payment_intent_id=?").get(pi.id);
    if (saleForCcx?.ccx_code && saleForCcx.ccx_fund > 0) {
      db.prepare("UPDATE ccx_teams SET fund_balance=fund_balance+?, total_earned=total_earned+? WHERE code=?")
        .run(saleForCcx.ccx_fund, saleForCcx.ccx_fund, saleForCcx.ccx_code);
    }

    // Seller wallet credit — credit seller's wallet with their payout
    if (saleForCcx?.seller_payout > 0) {
      const saleRow = db.prepare("SELECT * FROM sales WHERE payment_intent_id=?").get(pi.id);
      if (saleRow) {
        const sellerEmail = db.prepare("SELECT seller_email FROM listings WHERE id=?").get(listingId)?.seller_email;
        if (sellerEmail) {
          // Credit wallet on the seller's most recent used session row
          const latestSession = db.prepare("SELECT id FROM seller_sessions WHERE email=? AND used=1 ORDER BY created_at DESC LIMIT 1").get(sellerEmail);
          if (latestSession) {
            db.prepare("UPDATE seller_sessions SET wallet_balance=wallet_balance+?, wallet_total_earned=wallet_total_earned+? WHERE id=?")
              .run(saleRow.seller_payout, saleRow.seller_payout, latestSession.id);
          }
          // Log wallet event
          db.prepare("INSERT INTO seller_wallet_events (id,seller_email,sale_id,amount,type,description) VALUES (?,?,?,?,?,?)")
            .run(uuidv4(), sellerEmail, saleRow.id, saleRow.seller_payout, 'credit', `Sale: ${listingId}`);
        }
      }
    }

    // Buyer wallet credit confirmation — convert pending wallet deduction to confirmed
    const buyerWalletEmail = pi.metadata.buyerWalletEmail;
    if (buyerWalletEmail) {
      const saleRow2 = db.prepare("SELECT id FROM sales WHERE payment_intent_id=?").get(pi.id);
      if (saleRow2) {
        // Update the pending wallet event to confirmed type
        db.prepare("UPDATE seller_wallet_events SET type='wallet_purchase', description=? WHERE sale_id=? AND seller_email=? AND type='wallet_pending_purchase'")
          .run(`Wallet credit used for purchase: ${listingId}`, saleRow2.id, buyerWalletEmail);
      }
    }

    const listing = db.prepare("SELECT * FROM listings WHERE id=?").get(listingId);
    const sale    = db.prepare("SELECT * FROM sales WHERE payment_intent_id=?").get(pi.id);

    if (listing && sale) {
      // ── Buyer order confirmation email ────────────────────────────────────
      const insuredShipCents = (sale.shipping_charged || 0) + (sale.insurance_charged || 0);
      const priceFmt = `$${((sale.amount + insuredShipCents) / 100).toFixed(2)}`;
      const isPickupConfirm = sale.delivery_type === 'local_pickup' || sale.delivery_type === 'pickup';
      const shippingLine = isPickupConfirm
        ? `<p style="font-size:13px;color:#555;margin:8px 0 0;">Delivery: <strong>Local pickup</strong> — the seller will reach out to arrange.</p>`
        : `<p style="font-size:13px;color:#555;margin:8px 0 0;">Item $${(sale.amount / 100).toFixed(2)} · Insured shipping $${(insuredShipCents / 100).toFixed(2)}</p>
           <p style="font-size:13px;color:#555;margin:8px 0 0;">Your piece ships insured for $${((sale.insured_value || sale.amount) / 100).toFixed(2)}${sale.signature_required ? ', with a signature required on delivery' : ''}. The seller packs it to our requirements and sends us photos of the packed box before the label is released. You'll get a tracking number by email once it ships.</p>`;
      await sendEmail(sale.buyer_email, `Order confirmed: ${listing.title}`, emailTemplate('Order Confirmed ✓',
        `<p style="font-size:15px;color:#1A1A14;margin:0 0 16px;">Thanks for your purchase on Heirloom! Here's your order summary.</p>
         <div style="background:#E8E0D0;padding:16px 20px;margin-bottom:20px;">
           <p style="font-size:13px;color:#888;margin:0 0 4px;">Item</p>
           <p style="font-size:18px;font-weight:700;color:#1A1A14;margin:0 0 12px;">${listing.title}</p>
           <p style="font-size:13px;color:#888;margin:0 0 4px;">Total paid</p>
           <p style="font-size:24px;font-weight:700;color:#C8613F;margin:0;">${priceFmt}</p>
           ${shippingLine}
         </div>
         <p style="font-size:13px;color:#555;margin:0 0 16px;">Ship to: ${sale.buyer_name ? sale.buyer_name + ' · ' : ''}${sale.buyer_street1}, ${sale.buyer_city}, ${sale.buyer_state} ${sale.buyer_zip}</p>
         <p style="font-size:12px;color:#888;margin:0;">Questions about your order? Reply to this email and we'll help.</p>`
      )).catch(e => console.warn('[webhook] buyer confirm email failed:', e.message));

      const isPickup  = sale.delivery_type === 'local_pickup' || sale.delivery_type === 'pickup';
      const isDetour  = sale.delivery_type === 'detour';
      let labelUrl = null, trackingNumber = null, trackingUrl = null;
      let detourJobId = null;

      // ── Detour regional delivery — post job to Detour platform ───────────
      if (isDetour && process.env.DETOUR_API_URL && process.env.GOODKIT_API_KEY) {
        try {
          const sellerAddr = db.prepare("SELECT ship_name, ship_street1, ship_city, ship_state, ship_zip, ship_phone FROM seller_sessions WHERE email=? AND used=1 AND ship_street1 IS NOT NULL ORDER BY created_at DESC LIMIT 1").get(listing.seller_email);
          const WEIGHT_SIZE_MAP = { xs: 'small', sm: 'small', md: 'medium', lg: 'large' };
          const itemSize = WEIGHT_SIZE_MAP[getLabelTier(listing.weight_oz).tier] || 'medium';
          const detourPayload = {
            job_type:        'standard',
            title:           `Heirloom: ${listing.title}`,
            description:     `Heirloom marketplace sale. Item: ${listing.title}. Condition: ${listing.condition}.`,
            item_size:       itemSize,
            item_weight:     listing.weight_oz ? Math.ceil(listing.weight_oz / 16) + ' lb' : null,
            pickup_address:  sellerAddr?.ship_street1 || '',
            pickup_city:     sellerAddr?.ship_city    || 'Durango',
            pickup_state:    sellerAddr?.ship_state   || 'CO',
            pickup_zip:      sellerAddr?.ship_zip     || '',
            dropoff_address: sale.buyer_street1 || '',
            dropoff_city:    sale.buyer_city    || '',
            dropoff_state:   sale.buyer_state   || '',
            dropoff_zip:     sale.buyer_zip     || '',
            offered_price:   ((listing.shipping_estimate || 0) / 100).toFixed(2),
            seller_name:     listing.seller_name,
            seller_phone:    sellerAddr?.ship_phone || '',
            buyer_name:      sale.buyer_name || sale.buyer_email,
            notes:           `Heirloom order. Seller payout handled by Heirloom. Sale ID: ${sale.id}`
          };
          const detourBase = process.env.DETOUR_API_URL.startsWith('http') ? process.env.DETOUR_API_URL : `https://${process.env.DETOUR_API_URL}`;
          const dtRes = await fetch(`${detourBase}/api/jobs`, {
            method:  'POST',
            headers: { 'Content-Type': 'application/json', 'x-api-key': process.env.GOODKIT_API_KEY },
            body:    JSON.stringify(detourPayload)
          });
          const dtData = await dtRes.json();
          if (dtData.id) {
            detourJobId = dtData.id;
            db.prepare("UPDATE sales SET tracking_number=? WHERE id=?").run('DETOUR-' + detourJobId, sale.id);
            console.log(`Detour job created: ${detourJobId} for sale ${sale.id}`);
          } else {
            console.error('Detour job creation failed:', dtData);
          }
        } catch(dtErr) {
          console.error('Detour integration error:', dtErr.message);
        }
      }

      // Shipped sales: the label is NOT created here. The seller packs the piece to the
      // requirements below, uploads photos of the packed box in the portal, and the insured
      // label is released then (POST /seller/sales/:id/ship → generateLabelForSale).
      let packLink = `${BASE_URL}/portal`;
      if (!isPickup && !isDetour) {
        try {
          // One-time login link so the seller lands in the portal signed in
          const packToken = uuidv4() + uuidv4();
          db.prepare("INSERT INTO seller_sessions (id, email, token, role, expires_at) VALUES (?, ?, ?, 'seller', ?)")
            .run(uuidv4(), listing.seller_email, packToken, new Date(Date.now() + 14 * 24 * 60 * 60 * 1000).toISOString());
          packLink = `${BASE_URL}/portal?token=${packToken}`;
        } catch (e) { console.warn('[webhook] pack link token failed:', e.message); }
        if (!sale.buyer_street1) {
          await sendEmail(NOTIFY_EMAIL, `[Heirloom] Buyer address missing — sale ${sale.id}`,
            `Sale ID: ${sale.id}\nListing: ${listing.title}\nSeller: ${listing.seller_email}\nBuyer: ${sale.buyer_email}\n\nThe sale was paid without a buyer shipping address, so the label cannot be created until one is added.`
          ).catch(()=>{});
        }
      }
      const insuredFmt = `$${((sale.insured_value || sale.amount) / 100).toFixed(2)}`;

      // Email seller
      const sellerLabelSection = isPickup
        ? `<p style="font-size:13px;color:#555;margin:8px 0 0;">📍 Buyer will pick up — coordinate directly with them.</p>`
        : isDetour
        ? `<p style="font-size:13px;color:#555;margin:8px 0 0;">🚗 <strong>Detour regional delivery</strong> — a courier will contact you to arrange pickup.${detourJobId ? ` Job ID: ${detourJobId}` : ''}</p>`
        : `<p style="font-size:14px;font-weight:700;color:#1A1A14;margin:14px 0 4px;">Next: pack it, photograph it, get your label</p>
           <p style="font-size:13px;color:#555;margin:0;">This shipment is insured for ${insuredFmt}${sale.signature_required ? ' and needs a signature on delivery' : ''}. The insurer only pays a claim if the box was packed like this:</p>
           ${packingListHtml(listing.category)}
           <p style="font-size:13px;color:#555;margin:10px 0 0;">Take two photos: the piece in its box before you close it, and the sealed box. Upload them with the packed weight and box size, and your prepaid label is issued right away.</p>
           <a href="${packLink}" style="display:inline-block;margin-top:10px;background:#1A1A14;color:#C8613F;padding:10px 20px;font-size:13px;font-weight:600;text-decoration:none;">Upload packing photos →</a>`;

      await sendEmail(listing.seller_email, `Your ${listing.title} sold! 🎉`, emailTemplate('Item Sold!',
        `<p style="font-size:15px;color:#1A1A14;margin:0 0 16px;">Hi ${listing.seller_name}, your <strong>${listing.title}</strong> just sold!</p>
         <div style="background:#E8E0D0;padding:16px 20px;margin-bottom:20px;">
           <p style="font-size:13px;color:#888;margin:0 0 4px;">Your payout</p>
           <p style="font-size:28px;font-weight:700;color:#1A1A14;margin:0;">$${(sale.seller_payout/100).toFixed(2)}</p>
           ${sellerLabelSection}
           <p style="font-size:12px;color:#888;margin:12px 0 0;">Payout released 72 hours after delivery confirmation (or 7 days after the label is created if tracking isn't updated).</p>
         </div>`
      ));

      // Email buyer — purchase confirmation with buyer protection notice
      const payoutAfterDate = new Date(Date.now() + 7 * 24 * 60 * 60 * 1000);
      const protectionDeadline = payoutAfterDate.toLocaleDateString('en-US', { weekday: 'long', month: 'long', day: 'numeric', hour: 'numeric', minute: '2-digit', timeZoneName: 'short' });
      const flagUrl = `${process.env.SITE_URL || 'https://heirloomtrades.com'}/flag-purchase?sale=${sale.id}&email=${encodeURIComponent(sale.buyer_email)}`;
      const buyerPickupNote = isPickup
        ? `<p style="font-size:13px;color:#555;margin:8px 0 0;">📍 This is a local pickup — coordinate with the seller to arrange a meetup.</p>`
        : isDetour
        ? `<p style="font-size:13px;color:#555;margin:8px 0 0;">🚗 A Detour courier will deliver your item — you'll receive a separate notification when pickup is scheduled.</p>`
        : trackingNumber
          ? `<p style="font-size:13px;color:#555;margin:0 0 10px;">📦 Your item has been shipped.</p>
             <p style="font-size:13px;color:#555;margin:0 0 4px;"><strong>Tracking:</strong> ${trackingNumber}</p>
             ${trackingUrl ? `<a href="${trackingUrl}" style="display:inline-block;background:#C8613F;color:white;padding:10px 20px;font-size:13px;font-weight:600;text-decoration:none;margin-top:8px;">Track Package →</a>` : ''}`
          : `<p style="font-size:13px;color:#555;margin:8px 0 0;">📦 Your piece ships insured for ${insuredFmt}${sale.signature_required ? ', signature required on delivery' : ''}. You'll receive a tracking number once it's on its way.</p>`;

      await sendEmail(sale.buyer_email, `Order confirmed: ${listing.title}`, emailTemplate('Order Confirmed ✓',
        `<p style="font-size:15px;color:#1A1A14;margin:0 0 16px;">Thanks for your purchase! Your <strong>${listing.title}</strong> is confirmed.</p>
         <div style="background:#E8E0D0;padding:16px 20px;margin-bottom:20px;">
           <p style="font-size:13px;color:#888;margin:0 0 4px;">Amount paid</p>
           <p style="font-size:28px;font-weight:700;color:#1A1A14;margin:0 0 16px;">${priceFmt}</p>
           ${buyerPickupNote}
         </div>
         <div style="background:#EBF4EF;border:1px solid #1D5C3A;padding:16px 20px;margin-bottom:20px;">
           <p style="font-size:14px;font-weight:700;color:#1D5C3A;margin:0 0 8px;">🛡️ Heirloom Buyer Protection</p>
           <p style="font-size:13px;color:#333;margin:0 0 8px;">The seller's payout is held until <strong>72 hours after delivery</strong>. If the item doesn't arrive, isn't as described, or arrives damaged, report it within that window and we'll step in. If it is damaged, keep the box and all the packing material.</p>
           <a href="${flagUrl}" style="display:inline-block;background:#1D5C3A;color:white;padding:10px 20px;font-size:13px;font-weight:600;text-decoration:none;">Report a Problem →</a>
         </div>
         <p style="font-size:12px;color:#888;margin:0;">Questions? Reply to this email and we'll help.</p>`
      ));

      // Also send shipping notification separately if we have tracking
      if (!isPickup && !isDetour && trackingNumber) {
        await sendEmail(sale.buyer_email, `Your ${listing.title} is on its way!`, emailTemplate('Order Shipped 📦',
          `<p style="font-size:15px;color:#1A1A14;margin:0 0 16px;">Great news — your <strong>${listing.title}</strong> has been shipped!</p>
           <div style="background:#E8E0D0;padding:16px 20px;margin-bottom:20px;">
             <p style="font-size:13px;color:#888;margin:0 0 4px;">Tracking number</p>
             <p style="font-size:18px;font-weight:700;color:#1A1A14;margin:0 0 10px;">${trackingNumber}</p>
             ${trackingUrl ? `<a href="${trackingUrl}" style="display:inline-block;background:#C8613F;color:white;padding:10px 20px;font-size:13px;font-weight:600;text-decoration:none;">Track Package →</a>` : ''}
           </div>
           <p style="font-size:12px;color:#888;margin:0;">Questions? Reply to this email.</p>`
        ));
      }

      await sendEmail(NOTIFY_EMAIL, `[Heirloom] SOLD: ${listing.title}`, `Seller: ${listing.seller_email}\nPayout: $${(sale.seller_payout/100).toFixed(2)}\nBuyer paid: ${priceFmt} (item $${(sale.amount/100).toFixed(2)}, shipping $${((sale.shipping_charged||0)/100).toFixed(2)}, insurance $${((sale.insurance_charged||0)/100).toFixed(2)})\n${isPickup ? 'Local pickup, no label.' : isDetour ? 'Detour delivery.' : `Insured for ${insuredFmt}. Signature: ${sale.signature_required ? 'yes' : 'no'}. Label is released when the seller uploads packed-box photos.`}`);
    }
    console.log('Sold:', listingId);
  }

  // Reverse pending wallet deduction if payment failed
  if (event.type === 'payment_intent.payment_failed') {
    const pi = event.data.object;
    const buyerWalletEmail = pi.metadata?.buyerWalletEmail;
    if (buyerWalletEmail) {
      // Find and reverse the pending wallet deduction for this PI
      const saleRow = db.prepare("SELECT id FROM sales WHERE payment_intent_id=?").get(pi.id);
      if (saleRow) {
        // Get the pending deduction amount
        const pendingEvent = db.prepare("SELECT amount FROM seller_wallet_events WHERE sale_id=? AND seller_email=? AND type='wallet_pending_purchase'").get(saleRow.id, buyerWalletEmail);
        if (pendingEvent) {
          // Credit back the amount and remove pending marker
          db.prepare("DELETE FROM seller_wallet_events WHERE sale_id=? AND seller_email=? AND type='wallet_pending_purchase'")
            .run(saleRow.id, buyerWalletEmail);
          console.log(`[wallet] Reversed pending deduction for failed PI ${pi.id}: ${buyerWalletEmail} +${Math.abs(pendingEvent.amount)}`);
        }
      }
    }
  }

  res.json({ received: true });
});

// ── CCX — COLLEGIATE CYCLING EXCHANGE ─────────────────────────────────────────

// Generate a unique 6-char uppercase team code from school + team name
function generateCcxCode(school, teamName) {
  const base = (school + teamName).toUpperCase().replace(/[^A-Z]/g, '');
  const code = base.slice(0, 4) + Math.random().toString(36).slice(2, 4).toUpperCase();
  // Ensure uniqueness — retry on collision
  const existing = db.prepare("SELECT id FROM ccx_teams WHERE code=?").get(code);
  if (existing) return generateCcxCode(school, teamName + Math.random());
  return code;
}

// POST /ccx/register — captain registers their team
app.post('/ccx/register', async (req, res) => {
  try {
    const { team_name, school, captain_name, captain_email, payout_email } = req.body;
    if (!team_name || !school || !captain_name || !captain_email)
      return res.status(400).json({ error: 'team_name, school, captain_name, captain_email required' });

    // Check for duplicate email
    const existing = db.prepare("SELECT id, code FROM ccx_teams WHERE captain_email=?").get(captain_email);
    if (existing) return res.status(409).json({ error: 'A team is already registered with this email', code: existing.code });

    const id   = uuidv4();
    const code = generateCcxCode(school, team_name);
    db.prepare(`INSERT INTO ccx_teams (id, team_name, school, code, captain_name, captain_email, payout_email)
                VALUES (?, ?, ?, ?, ?, ?, ?)`).run(id, team_name, school, code, captain_name, captain_email, payout_email || captain_email);

    // Send partner welcome + team code block
    await sendPartnerWelcome({ to: captain_email, recipientName: captain_name, entityName: `${school} ${team_name}`, entityType: 'ccx_team', loginLink: `${BASE_URL}/ccx/dashboard?team=${id}` });
    // Also send a plain code email so they always have the code handy
    await sendEmail(captain_email, `Your Heirloom CCX team code: ${code}`, emailTemplate('Your Team Code ◉',
      `<p style="font-size:15px;color:#1A1A14;margin:0 0 16px;">Hi ${captain_name}, here's your team code to share with teammates:</p>
       <div style="background:#E8E0D0;padding:20px 24px;margin-bottom:20px;">
         <p style="font-size:11px;letter-spacing:0.15em;text-transform:uppercase;color:#888;margin:0 0 4px;">${school} · ${team_name}</p>
         <p style="font-size:40px;font-weight:900;color:#C8613F;letter-spacing:0.1em;margin:0;">${code}</p>
       </div>
       <p style="font-size:13px;color:#555;line-height:1.7;margin:0;">When teammates list gear and enter <strong>${code}</strong>, 2% of every sale flows into your team fund automatically — out of Heirloom's cut, not theirs.</p>`
    ));

    await sendEmail(NOTIFY_EMAIL, `[Heirloom CCX] New team: ${school} ${team_name}`, `Code: ${code}\nCaptain: ${captain_name} <${captain_email}>`);

    res.json({ success: true, code, team_id: id, message: `Team registered! Code: ${code}` });
  } catch(err) { res.status(500).json({ error: err.message }); }
});

// GET /ccx/dashboard — team captain dashboard page
app.get('/ccx/dashboard', (req, res) => {
  res.sendFile(path.join(__dirname, 'goodkit-ccx-dashboard.html'));
});

// GET /ccx/team/:id — team stats (for dashboard)
app.get('/ccx/team/:id', (req, res) => {
  try {
    const team = db.prepare("SELECT * FROM ccx_teams WHERE id=?").get(req.params.id);
    if (!team) return res.status(404).json({ error: 'Team not found' });

    const sales = db.prepare(`
      SELECT s.*, l.title, l.category, l.seller_name FROM sales s
      JOIN listings l ON s.listing_id = l.id
      WHERE s.ccx_code = ? AND s.status != 'pending'
      ORDER BY s.created_at DESC
    `).all(team.code);

    const payouts = db.prepare("SELECT * FROM ccx_payouts WHERE team_id=? ORDER BY created_at DESC").all(team.id);

    res.json({
      success: true,
      team: {
        id:            team.id,
        team_name:     team.team_name,
        school:        team.school,
        code:          team.code,
        captain_name:  team.captain_name,
        fund_balance:  team.fund_balance / 100,
        total_earned:  team.total_earned / 100,
        status:        team.status,
        created_at:    team.created_at
      },
      sales: sales.map(s => ({
        id:         s.id,
        title:      s.title,
        category:   s.category,
        seller:     s.seller_name,
        amount:     s.amount / 100,
        ccx_fund:   s.ccx_fund / 100,
        created_at: s.created_at
      })),
      payouts: payouts.map(p => ({ ...p, amount: p.amount / 100 }))
    });
  } catch(err) { res.status(500).json({ error: err.message }); }
});

// GET /ccx/verify?code=XXXXX — validate a CCX code at listing time
app.get('/ccx/verify', (req, res) => {
  try {
    const team = db.prepare("SELECT team_name, school, code FROM ccx_teams WHERE code=? AND status='active'").get(req.query.code);
    if (!team) return res.status(404).json({ valid: false, error: 'Invalid or inactive team code' });
    res.json({ valid: true, team_name: team.team_name, school: team.school, code: team.code });
  } catch(err) { res.status(500).json({ error: err.message }); }
});

// GET /ccx/teams/:code — public team storefront page
app.get('/ccx/teams/:code', (req, res) => {
  res.sendFile(path.join(__dirname, 'goodkit-ccx-team.html'));
});

// GET /ccx/teams/:code/data — JSON data for team storefront
app.get('/ccx/teams/:code/data', (req, res) => {
  try {
    const team = db.prepare("SELECT id, team_name, school, code, fund_balance, total_earned, created_at FROM ccx_teams WHERE code=? AND status='active'").get(req.params.code.toUpperCase());
    if (!team) return res.status(404).json({ error: 'Team not found' });

    const listings = db.prepare(`
      SELECT id, title, category, condition, price, shipping_estimate, photos, description, created_at
      FROM listings
      WHERE ccx_code=? AND status='approved'
      ORDER BY created_at DESC
    `).all(team.code);

    const salesCount = db.prepare("SELECT COUNT(*) as n FROM sales WHERE ccx_code=? AND status != 'pending'").get(team.code);

    res.json({
      success: true,
      team: {
        team_name:    team.team_name,
        school:       team.school,
        code:         team.code,
        total_earned: team.total_earned,
        created_at:   team.created_at
      },
      listings: listings.map(l => ({
        id:          l.id,
        title:       l.title,
        category:    l.category,
        condition:   l.condition,
        price:       l.price,
        shipping:    l.shipping_estimate,
        photos:      JSON.parse(l.photos || '[]'),
        description: l.description,
        created_at:  l.created_at
      })),
      sales_count: salesCount?.n || 0
    });
  } catch(err) { res.status(500).json({ error: err.message }); }
});

// GET /ccx — team registration page
app.get('/ccx', (req, res) => {
  res.sendFile(path.join(__dirname, 'goodkit-ccx-register.html'));
});

// ── ADMIN ─────────────────────────────────────────────────────────────────────

// GET /admin — admin dashboard page
app.get('/admin', (req, res) => {
  if (req.query.key && req.query.key === process.env.ADMIN_KEY) return res.redirect('/admin/home?key=' + encodeURIComponent(req.query.key));
  res.sendFile(path.join(__dirname, 'goodkit-admin.html'));
});

// Admin home: one page with every review screen and live counts

// ── ADMIN PAGES (HTML, accept ?key=) ─────────────────────────────────────────
const adminShell = (title, key, body) => `<!doctype html><meta name="viewport" content="width=device-width,initial-scale=1"><meta name="robots" content="noindex"><title>${escH(title)} - Heirloom Admin</title><body style="margin:0;background:#2A2724;color:#EDE6D8;font-family:Georgia,serif;padding:20px 16px 60px;max-width:900px;margin:auto"><style>a{color:#CDB68B}table{width:100%;border-collapse:collapse;font-size:14px}td,th{padding:8px 6px;border-bottom:1px solid #CDB68B33;text-align:left;vertical-align:top}th{color:#CDB68B;font-weight:normal;letter-spacing:.08em;font-size:12px;text-transform:uppercase}.b{background:#CDB68B;color:#1d1a17;border:0;padding:8px 12px;border-radius:4px;font:inherit;cursor:pointer}.s{overflow-x:auto}.m{color:#A39B8C;font-size:13px}</style><p><a href="/admin/home?key=${encodeURIComponent(key)}">&larr; Admin home</a></p><h1 style="font-weight:400;margin:6px 0 18px">${escH(title)}</h1>${body}</body>`;
const dollars = c => '$' + ((c || 0) / 100).toFixed(2);
app.get('/admin/p/listings', adminAuth, (req, res) => {
  const k = req.query.key;
  const rows = db.prepare("SELECT id,title,category,price,status,seller_name,seller_email,created_at FROM listings ORDER BY created_at DESC LIMIT 300").all();
  const tr = rows.map(l => `<tr><td><a href="/listing/${escH(l.id)}" target="_blank">${escH(l.title)}</a><div class="m">${escH(l.category || '')}</div></td><td>${dollars(l.price)}</td><td>${escH(l.status)}</td><td>${escH(l.seller_name || l.seller_email || '')}</td><td>${l.status === 'approved' ? `<button class="b" onclick="st('${escH(l.id)}','removed')">Remove</button>` : (l.status === 'removed' ? `<button class="b" onclick="st('${escH(l.id)}','approved')">Restore</button>` : '')}</td></tr>`).join('');
  res.send(adminShell('Listings', k, `<div class="s"><table><tr><th>Piece</th><th>Price</th><th>Status</th><th>Seller</th><th></th></tr>${tr || '<tr><td colspan=5>No listings yet.</td></tr>'}</table></div><script>function st(id,s){if(!confirm(s==='removed'?'Remove this listing from the site?':'Restore this listing?'))return;fetch('/admin/p/listings/'+id+'/status?key=${encodeURIComponent(k)}',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({status:s})}).then(r=>r.json()).then(()=>location.reload())}</script>`));
});
app.post('/admin/p/listings/:id/status', adminAuth, (req, res) => {
  const st = req.body && req.body.status;
  if (!['approved', 'removed'].includes(st)) return res.status(400).json({ error: 'bad status' });
  db.prepare('UPDATE listings SET status=? WHERE id=?').run(st, req.params.id);
  res.json({ success: true });
});
app.get('/admin/p/sales', adminAuth, (req, res) => {
  const k = req.query.key;
  const rows = db.prepare("SELECT s.id,s.status,s.amount,s.seller_payout,s.platform_payout,s.buyer_email,s.created_at,l.title,l.seller_email FROM sales s LEFT JOIN listings l ON s.listing_id=l.id ORDER BY s.created_at DESC LIMIT 300").all();
  const done = rows.filter(r => r.status !== 'pending' && r.status !== 'cancelled');
  const tot = done.reduce((a, r) => a + (r.amount || 0), 0), fee = done.reduce((a, r) => a + (r.platform_payout || 0), 0);
  const tr = rows.map(r => `<tr><td>${escH(r.title || '')}<div class="m">${escH(r.created_at || '')}</div></td><td>${dollars(r.amount)}</td><td>${dollars(r.seller_payout)}</td><td>${escH(r.status)}</td><td>${escH(r.buyer_email || '')}</td></tr>`).join('');
  res.send(adminShell('Sales', k, `<p class="m">${done.length} completed &middot; ${dollars(tot)} total &middot; ${dollars(fee)} to Heirloom</p><div class="s"><table><tr><th>Piece</th><th>Amount</th><th>Seller gets</th><th>Status</th><th>Buyer</th></tr>${tr || '<tr><td colspan=5>No sales yet.</td></tr>'}</table></div>`));
});
app.get('/admin/p/newsletter', adminAuth, (req, res) => {
  const k = req.query.key;
  const rows = db.prepare('SELECT email, source, active, created_at FROM newsletter_subscribers ORDER BY created_at DESC').all();
  const tr = rows.map(r => `<tr><td>${escH(r.email)}</td><td>${escH(r.source || '')}</td><td>${r.active ? 'yes' : 'no'}</td><td>${escH(r.created_at || '')}</td></tr>`).join('');
  res.send(adminShell('Newsletter', k, `<p class="m">${rows.length} total &middot; ${rows.filter(r => r.active).length} active &middot; <a href="/admin/newsletter?key=${encodeURIComponent(k)}&format=csv">Download CSV</a></p><div class="s"><table><tr><th>Email</th><th>Source</th><th>Active</th><th>Joined</th></tr>${tr || '<tr><td colspan=4>No subscribers yet.</td></tr>'}</table></div>`));
});
app.get('/admin/p/waitlist', adminAuth, (req, res) => {
  const k = req.query.key;
  const wl = db.prepare('SELECT email, created_at FROM collector_waitlist ORDER BY created_at DESC').all();
  const ym = new Date().toISOString().slice(0, 7);
  const use = db.prepare('SELECT email, n FROM collector_ai_usage WHERE ym=? ORDER BY n DESC LIMIT 25').all(ym);
  const nCol = db.prepare('SELECT COUNT(*) n FROM collectors').get().n;
  const nItems = db.prepare('SELECT COUNT(*) n FROM collection_items').get().n;
  const totalAi = use.reduce((t, r) => t + r.n, 0);
  const t1 = wl.map(r => `<tr><td>${escH(r.email)}</td><td>${escH(r.created_at || '')}</td></tr>`).join('');
  const t2 = use.map(r => `<tr><td>${escH(r.email)}</td><td>${r.n}</td></tr>`).join('');
  res.send(adminShell('Collector Plus', k, `<p class="m">${wl.length} on the waitlist &middot; ${nCol} collectors &middot; ${nItems} pieces cataloged &middot; ${totalAi} AI drafts this month (est. cost about $${(totalAi * 0.03).toFixed(2)}). Free limit: ${AI_FREE_PER_MONTH} per month each.</p><h3 style="font-weight:400">Waitlist</h3><div class="s"><table><tr><th>Email</th><th>Joined</th></tr>${t1 || '<tr><td colspan=2>No one yet</td></tr>'}</table></div><h3 style="font-weight:400">AI drafts used this month (top 25)</h3><div class="s"><table><tr><th>Email</th><th>Drafts</th></tr>${t2 || '<tr><td colspan=2>None yet</td></tr>'}</table></div>`));
});
app.get('/admin/p/analytics', adminAuth, (req, res) => {
  const k = req.query.key;
  const n = sql => { try { return db.prepare(sql).get().n; } catch (e) { return 0; } };
  const top = db.prepare("SELECT id,title,view_count,status FROM listings ORDER BY view_count DESC LIMIT 15").all();
  const stat = [['Live listings', n("SELECT COUNT(*) n FROM listings WHERE status='approved'")], ['Waiting for review', n("SELECT COUNT(*) n FROM listings WHERE status='pending_review'")], ['Sold', n("SELECT COUNT(*) n FROM listings WHERE status='sold'")], ['Total views', n("SELECT COALESCE(SUM(view_count),0) n FROM listings")], ['Newsletter signups', n('SELECT COUNT(*) n FROM newsletter_subscribers')], ['Collectors', n('SELECT COUNT(*) n FROM collectors')], ['Collection pieces', n('SELECT COUNT(*) n FROM collection_items')], ['Stories shared', n('SELECT COUNT(*) n FROM art_stories')]];
  const cards = stat.map(([a, b]) => `<div style="border:1px solid #CDB68B55;padding:14px;border-radius:8px"><div class="m">${a}</div><div style="font-size:28px">${b}</div></div>`).join('');
  const tr = top.map(l => `<tr><td><a href="/listing/${escH(l.id)}" target="_blank">${escH(l.title)}</a></td><td>${l.view_count || 0}</td><td>${escH(l.status)}</td></tr>`).join('');
  res.send(adminShell('Analytics', k, `<div style="display:grid;grid-template-columns:repeat(auto-fit,minmax(150px,1fr));gap:12px;margin-bottom:24px">${cards}</div><h3 style="font-weight:400">Most viewed</h3><div class="s"><table><tr><th>Listing</th><th>Views</th><th>Status</th></tr>${tr || '<tr><td colspan=3>No views yet.</td></tr>'}</table></div>`));
});
app.get('/admin/p/backups', adminAuth, async (req, res) => {
  const k = req.query.key;
  let list = '';
  try {
    const r = await r2.send(new ListObjectsV2Command({ Bucket: R2_BUCKET, Prefix: 'backups/', MaxKeys: 50 }));
    list = (r.Contents || []).sort((a, b) => new Date(b.LastModified) - new Date(a.LastModified)).map(f => `<tr><td>${escH(f.Key)}</td><td>${(f.Size / 1024).toFixed(1)} KB</td><td>${escH(String(f.LastModified))}</td></tr>`).join('');
  } catch (e) { list = `<tr><td colspan=3>Could not read backups: ${escH(e.message)}</td></tr>`; }
  res.send(adminShell('Backups', k, `<p><button class="b" onclick="this.disabled=true;this.textContent='Backing up...';fetch('/admin/p/backups/run?key=${encodeURIComponent(k)}',{method:'POST'}).then(r=>r.json()).then(()=>location.reload())">Back up now</button></p><div class="s"><table><tr><th>File</th><th>Size</th><th>Saved</th></tr>${list || '<tr><td colspan=3>No backups yet.</td></tr>'}</table></div>`));
});
app.post('/admin/p/backups/run', adminAuth, async (req, res) => { res.json(await runBackup()); });

app.get('/admin/home', adminAuth, (req, res) => {
  const n = (sql) => { try { return db.prepare(sql).get().n; } catch (e) { return 0; } };
  const k = encodeURIComponent(req.query.key);
  const items = [
    ['Review listings', '/admin/review-queue', n("SELECT COUNT(*) n FROM listings WHERE status='pending_review'"), 'waiting', 'Approve or reject new listings'],
    ['Review stories', '/admin/stories', n("SELECT COUNT(*) n FROM art_stories WHERE status='pending'"), 'waiting', 'Share-your-art submissions'],
    ['Shops and Heirloom Selects', '/admin/shops-review', n("SELECT COUNT(*) n FROM shop_applications WHERE status='pending'"), 'applications', 'Approve shops, create your house shop'],
    ['Collection inquiries', '/admin/leads', n("SELECT COUNT(*) n FROM consign_leads WHERE status='new'"), 'waiting', 'People who want help selling'],
    ['Live listings', '/admin/p/listings', n("SELECT COUNT(*) n FROM listings WHERE status='approved'"), 'live', 'All listings'],
    ['Sales', '/admin/p/sales', n("SELECT COUNT(*) n FROM sales WHERE status NOT IN ('pending','cancelled')"), 'sales', 'Orders and shipping'],
    ['Newsletter', '/admin/p/newsletter', n("SELECT COUNT(*) n FROM newsletter_subscribers"), 'subscribers', 'Signups'],
    ['Collector Plus waitlist', '/admin/p/waitlist', n('SELECT COUNT(*) n FROM collector_waitlist'), 'waiting', 'Interest in the paid tier, AI usage'],
    ['Analytics', '/admin/p/analytics', null, '', 'Traffic and activity'],
    ['Backups', '/admin/p/backups', null, '', 'Database backups'],
    ['Old dashboard', '/admin', null, '', 'Legacy admin page']
  ];
  const card = ([t, u, c, l, d]) => `<a href="${u}${u === '/admin' ? '' : '?key=' + k}" style="display:block;text-decoration:none;color:#EDE6D8;background:#3a3631;border:1px solid #CDB68B55;border-radius:10px;padding:18px 20px"><div style="display:flex;justify-content:space-between;align-items:baseline"><b style="font-size:19px">${t}</b>${c === null ? '' : `<span style="color:${c > 0 && /waiting|applications/.test(l) ? '#e08a63' : '#CDB68B'};font-size:22px">${c} <small style="font-size:12px;letter-spacing:.1em;text-transform:uppercase">${l}</small></span>`}</div><div style="color:#b8b0a2;margin-top:6px;font-size:14px">${d}</div></a>`;
  res.send(`<!doctype html><meta name="viewport" content="width=device-width,initial-scale=1"><meta name="robots" content="noindex"><title>Heirloom Admin</title><body style="margin:0;background:#2A2724;color:#EDE6D8;font-family:Georgia,serif"><div style="max-width:720px;margin:0 auto;padding:28px 16px 60px"><h1 style="font-weight:400;letter-spacing:.04em;margin:0 0 4px">Heirloom Admin</h1><p style="color:#b8b0a2;margin:0 0 22px">Everything in one place. Bookmark this page.</p><div style="display:grid;gap:12px">${items.map(card).join('')}</div></div></body>`);
});

// CORS preflight for admin endpoints (allows claude.ai artifact to call Railway)
app.options('/admin/:path*', (req, res) => {
  res.set('Access-Control-Allow-Origin', '*');
  res.set('Access-Control-Allow-Methods', 'GET,POST,OPTIONS');
  res.set('Access-Control-Allow-Headers', 'Content-Type');
  res.sendStatus(204);
});

// GET /admin/overview — full dashboard data in one shot
app.get('/admin/overview', (req, res) => {
  res.set('Access-Control-Allow-Origin', '*');
  const { adminKey } = req.query;
  if (adminKey !== process.env.ADMIN_KEY) return res.status(401).json({ error: 'Unauthorized' });
  try {
    const sales = db.prepare(`
      SELECT s.*, l.title, l.seller_email, l.seller_name, l.ccx_code as listing_ccx
      FROM sales s JOIN listings l ON s.listing_id=l.id
      ORDER BY s.created_at DESC LIMIT 100
    `).all();

    const completeSales = sales.filter(s => s.status !== 'pending');
    const gmv           = completeSales.reduce((sum, s) => sum + s.amount, 0);
    const platformGross = completeSales.reduce((sum, s) => sum + s.platform_payout, 0);
    const sellerOwed    = db.prepare("SELECT SUM(seller_payout) as t FROM sales WHERE status='complete'").get().t || 0;
    const ccxOwed       = db.prepare("SELECT SUM(fund_balance) as t FROM ccx_teams WHERE fund_balance > 0").get().t || 0;

    const teams = db.prepare("SELECT * FROM ccx_teams ORDER BY fund_balance DESC").all();
    const listings = db.prepare("SELECT id,title,seller_name,seller_email,status,price,created_at,ccx_code FROM listings ORDER BY created_at DESC LIMIT 50").all();

    res.json({
      success: true,
      stats: {
        gmv:            gmv / 100,
        platform_gross: platformGross / 100,
        seller_owed:    sellerOwed / 100,
        ccx_owed:       ccxOwed / 100,
        sale_count:     completeSales.length,
        listing_count:  db.prepare("SELECT COUNT(*) as c FROM listings WHERE status='approved'").get().c,
        team_count:     teams.length
      },
      recent_sales: sales.slice(0, 50).map(s => ({
        id:          s.id,
        title:       s.title,
        seller_name: s.seller_name,
        amount:      s.amount / 100,
        seller_payout: s.seller_payout / 100,
        platform_payout: s.platform_payout / 100,
        ccx_code:    s.ccx_code,
        ccx_fund:    (s.ccx_fund || 0) / 100,
        status:      s.status,
        created_at:  s.created_at
      })),
      ccx_teams: teams.map(t => ({
        id:            t.id,
        team_name:     t.team_name,
        school:        t.school,
        code:          t.code,
        captain_name:  t.captain_name,
        captain_email: t.captain_email,
        payout_email:  t.payout_email || t.captain_email,
        fund_balance:  t.fund_balance / 100,
        total_earned:  t.total_earned / 100,
        status:        t.status,
        created_at:    t.created_at
      })),
      listings: listings.map(l => ({
        id:           l.id,
        title:        l.title,
        seller_name:  l.seller_name,
        seller_email: l.seller_email,
        status:       l.status,
        price:        l.price / 100,
        ccx_code:     l.ccx_code,
        created_at:   l.created_at
      }))
    });
  } catch(err) { res.status(500).json({ error: err.message }); }
});

// POST /admin/ccx/payout — mark a team fund as paid out
app.post('/admin/ccx/payout', (req, res) => {
  res.set('Access-Control-Allow-Origin', '*');
  const { adminKey, team_id, note } = req.body;
  if (adminKey !== process.env.ADMIN_KEY) return res.status(401).json({ error: 'Unauthorized' });
  try {
    const team = db.prepare("SELECT * FROM ccx_teams WHERE id=?").get(team_id);
    if (!team) return res.status(404).json({ error: 'Team not found' });
    if (team.fund_balance <= 0) return res.status(400).json({ error: 'No balance to pay out' });
    const amount = team.fund_balance;
    db.prepare("INSERT INTO ccx_payouts (id,team_id,amount,status,created_at,paid_at) VALUES (?,?,?,'paid',datetime('now'),datetime('now'))")
      .run(uuidv4(), team_id, amount);
    db.prepare("UPDATE ccx_teams SET fund_balance=0 WHERE id=?").run(team_id);
    res.json({ success: true, team_name: team.team_name, amount_paid: amount / 100, payout_email: team.payout_email || team.captain_email });
  } catch(err) { res.status(500).json({ error: err.message }); }
});

app.post('/admin/release-payouts', async (req, res) => {
  const { adminKey } = req.body;
  if (adminKey !== process.env.ADMIN_KEY) return res.status(401).json({ error: 'Unauthorized' });
  try {
    const now = new Date().toISOString();
    // Use payout_after if set; fall back to 72hr from created_at for older rows
    const pending = db.prepare(`
      SELECT s.*, l.stripe_account_id FROM sales s
      JOIN listings l ON s.listing_id = l.id
      WHERE s.status IN ('delivered', 'pending_shipment')
        AND s.buyer_flagged = 0
        -- a shipped sale with no label yet has not left the seller; never release it on the clock alone
        AND (s.status = 'delivered' OR COALESCE(s.delivery_type,'ship') != 'ship' OR s.tracking_number IS NOT NULL)
        AND (
          (s.payout_after IS NOT NULL AND s.payout_after <= ?)
          OR (s.payout_after IS NULL AND s.created_at <= datetime(?, '-7 days'))
        )
    `).all(now, now);
    let released = 0;
    for (const sale of pending) {
      try {
        db.prepare("UPDATE sales SET status='paid_out' WHERE id=?").run(sale.id);
        released++;
      } catch(err) { console.error('Payout error', sale.id, err.message); }
    }
    // Count how many are held due to disputes
    const flagged = db.prepare("SELECT COUNT(*) as n FROM sales WHERE status IN ('delivered','pending_shipment') AND buyer_flagged=1").get().n;
    res.json({ success: true, released, held_for_dispute: flagged });
  } catch(err) { res.status(500).json({ error: err.message }); }
});

// Buyer flags a problem — holds payout until admin resolves
app.post('/sales/:id/flag', async (req, res) => {
  try {
    const { email, reason } = req.body;
    if (!email || !reason) return res.status(400).json({ error: 'email and reason required' });
    const sale = db.prepare("SELECT * FROM sales WHERE id=?").get(req.params.id);
    if (!sale) return res.status(404).json({ error: 'Sale not found' });
    if (sale.buyer_email.toLowerCase() !== email.toLowerCase())
      return res.status(403).json({ error: 'Email does not match this order' });
    if (sale.status === 'paid_out')
      return res.status(400).json({ error: 'Payout window has closed — contact support directly.' });
    if (sale.buyer_flagged)
      return res.status(400).json({ error: 'This order is already flagged — we will follow up.' });

    db.prepare("UPDATE sales SET buyer_flagged=1, flag_reason=? WHERE id=?").run(reason, sale.id);

    // Notify admin
    const listing = db.prepare("SELECT title FROM listings WHERE id=?").get(sale.listing_id);
    await sendEmail(NOTIFY_EMAIL,
      `[Heirloom] DISPUTE: ${listing?.title || sale.listing_id}`,
      `Sale ID: ${sale.id}\nBuyer: ${sale.buyer_email}\nReason: ${reason}\nAmount: $${(sale.amount/100).toFixed(2)}\nSeller payout HELD.\n\nInsured value: $${((sale.insured_value||0)/100).toFixed(2)}\nTracking: ${sale.tracking_number || 'n/a'}\nDelivered: ${sale.delivered_at || 'not confirmed'}\nSeller's packing photos:\n${(() => { try { return JSON.parse(sale.packing_photos || '[]').map(p => BASE_URL + p).join('\n') || 'none on file'; } catch (e) { return 'none on file'; } })()}\n\nFor damage or loss: get the buyer's photos (damage, box, packing, label), then file the claim from the shipment in Shippo.`
    );

    res.json({ success: true, message: 'Your dispute has been filed. We will review and follow up within 24 hours. The seller payout is on hold.' });
  } catch(err) { res.status(500).json({ error: err.message }); }
});

// Admin resolves a dispute — releases or refunds
app.post('/admin/sales/:id/resolve-flag', (req, res) => {
  const { adminKey, resolution } = req.body; // resolution: 'release' | 'refund'
  if (adminKey !== process.env.ADMIN_KEY) return res.status(401).json({ error: 'Unauthorized' });
  if (!['release', 'refund'].includes(resolution)) return res.status(400).json({ error: "resolution must be 'release' or 'refund'" });
  try {
    const sale = db.prepare("SELECT * FROM sales WHERE id=?").get(req.params.id);
    if (!sale) return res.status(404).json({ error: 'Sale not found' });
    if (resolution === 'release') {
      db.prepare("UPDATE sales SET buyer_flagged=0, flag_reason=NULL, status='paid_out' WHERE id=?").run(req.params.id);
      res.json({ success: true, action: 'released — payout marked paid_out' });
    } else {
      // Mark as refunded — actual Stripe refund must be issued manually for now
      db.prepare("UPDATE sales SET buyer_flagged=0, status='refunded' WHERE id=?").run(req.params.id);
      res.json({ success: true, action: 'marked refunded — issue Stripe refund manually in dashboard', payment_intent_id: sale.payment_intent_id });
    }
  } catch(err) { res.status(500).json({ error: err.message }); }
});

app.get('/admin/emails', (req, res) => {
  const key = req.headers['x-admin-key'] || req.query.key || req.query.adminKey;
  if (key !== process.env.ADMIN_KEY) return res.status(401).json({ error: 'Unauthorized' });
  try {
    const map = new Map(); // email -> {email, sources: Set, name}
    const add = (email, source, name) => {
      if (!email) return;
      const e = email.toLowerCase().trim();
      if (!map.has(e)) map.set(e, { email: e, name: name || '', sources: new Set() });
      map.get(e).sources.add(source);
      if (name && !map.get(e).name) map.get(e).name = name;
    };
    db.prepare("SELECT DISTINCT email FROM seller_sessions WHERE used=1").all().forEach(r => add(r.email, 'seller'));
    db.prepare("SELECT DISTINCT buyer_email, buyer_name FROM sales").all().forEach(r => add(r.buyer_email, 'buyer', r.buyer_name));
    db.prepare("SELECT DISTINCT email FROM listing_alerts WHERE active=1").all().forEach(r => add(r.email, 'alert_subscriber'));
    db.prepare("SELECT DISTINCT buyer_email, buyer_name FROM offers").all().forEach(r => add(r.buyer_email, 'offer', r.buyer_name));
    const list = [...map.values()].map(r => ({ email: r.email, name: r.name, sources: [...r.sources] }))
      .sort((a, b) => a.email.localeCompare(b.email));
    res.json({ success: true, count: list.length, emails: list });
  } catch(err) { res.status(500).json({ error: err.message }); }
});

app.get('/admin/alerts', (req, res) => {
  const key = req.headers['x-admin-key'] || req.query.key || req.query.adminKey;
  if (key !== process.env.ADMIN_KEY) return res.status(401).json({ error: 'Unauthorized' });
  try {
    const alerts = db.prepare("SELECT email, category, max_price, condition, active, created_at FROM listing_alerts ORDER BY created_at DESC").all();
    res.json({ success: true, count: alerts.length, alerts });
  } catch(err) { res.status(500).json({ error: err.message }); }
});

app.get('/admin/listings', (req, res) => {
  const { adminKey } = req.query;
  if (adminKey !== process.env.ADMIN_KEY) return res.status(401).json({ error: 'Unauthorized' });
  try {
    res.json({
      success: true,
      listings: db.prepare("SELECT * FROM listings ORDER BY created_at DESC").all()
        .map(l => ({ ...l, photos: JSON.parse(l.photos || '[]'), price: l.price / 100, shipping_estimate: (l.shipping_estimate || 0) / 100 }))
    });
  } catch(err) { res.status(500).json({ error: err.message }); }
});

app.patch('/admin/listings/:id', (req, res) => {
  const { adminKey, status } = req.body;
  if (adminKey !== process.env.ADMIN_KEY) return res.status(401).json({ error: 'Unauthorized' });
  try { db.prepare("UPDATE listings SET status=? WHERE id=?").run(status, req.params.id); res.json({ success: true }); }
  catch(err) { res.status(500).json({ error: err.message }); }
});

app.patch('/admin/listings/:id/keywords', (req, res) => {
  const key = req.headers['x-admin-key'] || req.body.adminKey;
  if (key !== process.env.ADMIN_KEY) return res.status(401).json({ error: 'Unauthorized' });
  const { keywords, title } = req.body;
  try {
    const updates = [];
    const params = [];
    if (keywords !== undefined) { updates.push('keywords=?'); params.push(keywords); }
    if (title !== undefined)    { updates.push('title=?');    params.push(title); }
    if (!updates.length) return res.status(400).json({ error: 'Provide keywords and/or title' });
    params.push(req.params.id);
    db.prepare(`UPDATE listings SET ${updates.join(',')} WHERE id=?`).run(...params);
    const listing = db.prepare('SELECT id, title, keywords FROM listings WHERE id=?').get(req.params.id);
    res.json({ success: true, listing });
  } catch(err) { res.status(500).json({ error: err.message }); }
});

app.patch('/admin/listings/:id/stripe-account', (req, res) => {
  const { adminKey, stripe_account_id } = req.body;
  if (adminKey !== process.env.ADMIN_KEY) return res.status(401).json({ error: 'Unauthorized' });
  try { db.prepare("UPDATE listings SET stripe_account_id=? WHERE id=?").run(stripe_account_id || null, req.params.id); res.json({ success: true }); }
  catch(err) { res.status(500).json({ error: err.message }); }
});

// ── FOUNDING SELLER MANAGEMENT ───────────────────────────────────────────────

// GET /admin/founding-sellers — list all founding sellers + count vs cap
app.get('/admin/founding-sellers', (req, res) => {
  const key = req.query.adminKey || req.query.key;
  if (key !== process.env.ADMIN_KEY) return res.status(401).json({ error: 'Unauthorized' });
  try {
    const individuals = db.prepare("SELECT email, name, created_at, seller_tier FROM seller_sessions WHERE seller_tier='founding' ORDER BY created_at ASC").all();
    const shops       = db.prepare("SELECT contact_email as email, shop_name as name, created_at, seller_tier FROM shop_accounts WHERE seller_tier='founding' ORDER BY created_at ASC").all();
    const count       = individuals.length + shops.length;
    res.json({ count, cap: FOUNDING_SELLER_CAP, spots_remaining: Math.max(0, FOUNDING_SELLER_CAP - count), individuals, shops });
  } catch(err) { res.status(500).json({ error: err.message }); }
});

// POST /admin/founding-sellers/grant — upgrade a seller to founding tier
// Body: { adminKey, email, type: 'individual'|'shop' }
app.post('/admin/founding-sellers/grant', (req, res) => {
  const { adminKey, email, type } = req.body;
  if (adminKey !== process.env.ADMIN_KEY) return res.status(401).json({ error: 'Unauthorized' });
  if (!email) return res.status(400).json({ error: 'email required' });
  try {
    const count = getFoundingSellerCount();
    if (count >= FOUNDING_SELLER_CAP) return res.status(400).json({ error: `Founding seller cap of ${FOUNDING_SELLER_CAP} reached` });
    if (type === 'shop') {
      const shop = db.prepare("SELECT id FROM shop_accounts WHERE contact_email=?").get(email);
      if (!shop) return res.status(404).json({ error: 'Shop not found' });
      db.prepare("UPDATE shop_accounts SET seller_tier='founding' WHERE contact_email=?").run(email);
    } else {
      const seller = db.prepare("SELECT email FROM seller_sessions WHERE email=?").get(email);
      if (!seller) return res.status(404).json({ error: 'Seller not found' });
      db.prepare("UPDATE seller_sessions SET seller_tier='founding' WHERE email=?").run(email);
    }
    logFoundingAction('grant', email, type || 'individual', req.ip);
    res.json({ success: true, email, tier: 'founding', spots_remaining: FOUNDING_SELLER_CAP - count - 1 });
  } catch(err) { res.status(500).json({ error: err.message }); }
});

// POST /admin/founding-sellers/revoke — revert a founding seller to standard
app.post('/admin/founding-sellers/revoke', (req, res) => {
  const { adminKey, email, type } = req.body;
  if (adminKey !== process.env.ADMIN_KEY) return res.status(401).json({ error: 'Unauthorized' });
  if (!email) return res.status(400).json({ error: 'email required' });
  try {
    if (type === 'shop') {
      db.prepare("UPDATE shop_accounts SET seller_tier='standard' WHERE contact_email=?").run(email);
    } else {
      db.prepare("UPDATE seller_sessions SET seller_tier='standard' WHERE email=?").run(email);
    }
    logFoundingAction('revoke', email, type || 'individual', req.ip);
    res.json({ success: true, email, tier: 'standard' });
  } catch(err) { res.status(500).json({ error: err.message }); }
});

// GET /admin/founding-sellers/log
app.get('/admin/founding-sellers/log', (req, res) => {
  const key = req.query.adminKey || req.query.key;
  if (key !== process.env.ADMIN_KEY) return res.status(401).json({ error: 'Unauthorized' });
  try {
    const log = db.prepare("SELECT * FROM founding_seller_log ORDER BY created_at DESC LIMIT 200").all();
    res.json({ log });
  } catch(err) { res.status(500).json({ error: err.message }); }
});

app.get('/admin/sales', (req, res) => {
  const { adminKey } = req.query;
  if (adminKey !== process.env.ADMIN_KEY) return res.status(401).json({ error: 'Unauthorized' });
  try {
    const sales = db.prepare("SELECT s.*, l.title, l.seller_email, l.seller_name FROM sales s JOIN listings l ON s.listing_id=l.id ORDER BY s.created_at DESC").all()
      .map(s => ({ ...s, amount: s.amount/100, seller_payout: s.seller_payout/100, platform_payout: s.platform_payout/100 }));
    const totalRevenue  = sales.filter(s => s.status !== 'pending').reduce((sum, s) => sum + s.platform_payout, 0);
    const totalPaidOut  = sales.filter(s => s.status === 'paid_out').reduce((sum, s) => sum + s.seller_payout, 0);
    res.json({ success: true, stats: { totalRevenue, totalPaidOut, saleCount: sales.length }, sales });
  } catch(err) { res.status(500).json({ error: err.message }); }
});

// Analytics — listing views, top listings, daily traffic
app.get('/admin/analytics', (req, res) => {
  const key = req.headers['x-admin-key'] || req.query.key || req.query.adminKey;
  if (key !== process.env.ADMIN_KEY) return res.status(401).json({ error: 'Unauthorized' });
  try {
    const topListings = db.prepare(`
      SELECT id, title, category, price, condition, status, view_count, created_at
      FROM listings
      ORDER BY view_count DESC
      LIMIT 20
    `).all().map(l => ({ ...l, price: l.price / 100 }));

    const totalViews   = db.prepare("SELECT COALESCE(SUM(view_count),0) AS total FROM listings").get().total;
    const activeCount  = db.prepare("SELECT COUNT(*) AS n FROM listings WHERE status='approved'").get().n;
    const soldCount    = db.prepare("SELECT COUNT(*) AS n FROM listings WHERE status='sold'").get().n;
    const alertCount   = db.prepare("SELECT COUNT(*) AS n FROM listing_alerts WHERE active=1").get().n;

    res.json({
      success: true,
      summary: { totalViews, activeListings: activeCount, soldListings: soldCount, alertSubscribers: alertCount },
      topListings
    });
  } catch(err) { res.status(500).json({ error: err.message }); }
});

// Utility: preview fee split for any price
app.get('/split/:price', (req, res) => {
  const priceInCents = Math.round(parseFloat(req.params.price) * 100);
  if (isNaN(priceInCents) || priceInCents < 100) return res.status(400).json({ error: 'Invalid price' });
  const shippingCents = Math.round(parseFloat(req.query.shipping || 0) * 100);
  const weightOz      = parseInt(req.query.weight || 0);
  const split = calculateSplit(priceInCents, shippingCents);
  const label = getLabelTier(weightOz);
  res.json({ ...split, label });
});

// ── BACKUP ────────────────────────────────────────────────────────────────────

async function runBackup() {
  if (!R2_ENABLED) { console.log('Backup skipped — R2 not configured'); return { success: false, reason: 'R2 not configured' }; }
  try {
    const dbBuffer  = fs.readFileSync(DB_PATH);
    const now       = new Date();
    const timestamp = now.toISOString().replace(/[:.]/g, '-').slice(0, 19);
    const key       = `backups/${now.getFullYear()}/${String(now.getMonth()+1).padStart(2,'0')}/marketplace-${timestamp}.db`;
    await r2.send(new PutObjectCommand({
      Bucket: R2_BUCKET, Key: key, Body: dbBuffer,
      ContentType: 'application/octet-stream',
      Metadata: {
        timestamp:     now.toISOString(),
        db_size:       String(dbBuffer.length),
        listing_count: String(db.prepare("SELECT COUNT(*) as c FROM listings").get().c),
        sale_count:    String(db.prepare("SELECT COUNT(*) as c FROM sales").get().c)
      }
    }));
    console.log(`✓ Backup: ${key} (${(dbBuffer.length/1024).toFixed(1)} KB)`);
    if (now.getDay() === 0) {
      const lc = db.prepare("SELECT COUNT(*) as c FROM listings").get().c;
      const sc = db.prepare("SELECT COUNT(*) as c FROM sales").get().c;
      const po = db.prepare("SELECT SUM(seller_payout) as t FROM sales WHERE status='paid_out'").get().t || 0;
      const pr = db.prepare("SELECT SUM(platform_payout) as t FROM sales WHERE status IN ('delivered','paid_out')").get().t || 0;
      await sendEmail(NOTIFY_EMAIL, 'Heirloom — Weekly Backup', emailTemplate('Weekly Backup ✓',
        `<div style="background:#E8E0D0;padding:16px 20px;">
           <p style="font-size:14px;color:#1A1A14;margin:0 0 6px;"><strong>File:</strong> ${key}</p>
           <p style="font-size:14px;color:#1A1A14;margin:0 0 6px;"><strong>Size:</strong> ${(dbBuffer.length/1024).toFixed(1)} KB</p>
           <p style="font-size:14px;color:#1A1A14;margin:0 0 6px;"><strong>Listings:</strong> ${lc}</p>
           <p style="font-size:14px;color:#1A1A14;margin:0 0 6px;"><strong>Sales:</strong> ${sc}</p>
           <p style="font-size:14px;color:#1A1A14;margin:0 0 6px;"><strong>Total paid out to sellers:</strong> $${(po/100).toFixed(2)}</p>
           <p style="font-size:14px;color:#C8613F;margin:0;"><strong>Platform revenue (15% fees):</strong> $${(pr/100).toFixed(2)}</p>
         </div>`
      ));
    }
    return { success: true, key, size: dbBuffer.length };
  } catch(err) { console.error('Backup error:', err.message); return { success: false, error: err.message }; }
}

app.post('/admin/backup', async (req, res) => {
  const { adminKey } = req.body;
  if (adminKey !== process.env.ADMIN_KEY) return res.status(401).json({ error: 'Unauthorized' });
  res.json(await runBackup());
});

app.get('/admin/backups', async (req, res) => {
  const { adminKey } = req.query;
  if (adminKey !== process.env.ADMIN_KEY) return res.status(401).json({ error: 'Unauthorized' });
  try {
    const response = await r2.send(new ListObjectsV2Command({ Bucket: R2_BUCKET, Prefix: 'backups/', MaxKeys: 50 }));
    const files = (response.Contents || []).sort((a, b) => new Date(b.LastModified) - new Date(a.LastModified))
      .map(f => ({ key: f.Key, size: (f.Size/1024).toFixed(1) + ' KB', lastModified: f.LastModified }));
    res.json({ success: true, count: files.length, backups: files });
  } catch(err) { res.status(500).json({ error: err.message }); }
});

// ── SEO ROUTES ────────────────────────────────────────────────────────────────

const SITE_URL = 'https://heirloomtrades.com';

// robots.txt — serve different rules for api subdomain vs main site
app.get('/robots.txt', (req, res) => {
  res.type('text/plain');
  const host = req.headers.host || '';
  if (host.startsWith('api.')) {
    // Block all crawling of the API subdomain
    res.send(`User-agent: *\nDisallow: /`);
  } else {
    res.send(`User-agent: *
Allow: /
Disallow: /admin
Disallow: /goodkit-admin.html
Disallow: /goodkit-seller-portal.html
Disallow: /goodkit-ccx-dashboard.html
Disallow: /flag-purchase
Disallow: /community/

Sitemap: ${SITE_URL}/sitemap.xml`);
  }
});

// sitemap.xml — REMOVED duplicate; real sitemap is registered below after CATEGORY_GROUPS

function slugify(str) {
  return (str || '').toLowerCase().replace(/[^a-z0-9]+/g, '-').replace(/^-|-$/g, '').slice(0, 60);
}

// Category groups for landing pages
const CATEGORY_GROUPS = [
  { slug: 'pottery',        label: 'Pueblo Pottery',    desc: 'Pueblo pottery from Acoma, Hopi, Santa Clara, San Ildefonso, Zuni, and micaceous traditions — vintage and contemporary, with maker and provenance details.', cats: ['Acoma Pottery','Hopi Pottery','Santa Clara Pottery','San Ildefonso Pottery','Zuni Pottery','Micaceous Pottery','Storytellers','Other Pueblo Pottery'] },
  { slug: 'jewelry',        label: 'Silver & Turquoise Jewelry', desc: 'Handmade Native American silver and turquoise jewelry: cuffs, rings, necklaces, earrings, concho belts, and inlay work.', cats: ['Bracelets & Cuffs','Rings','Necklaces','Earrings','Zuni Inlay & Needlepoint','Heishi & Beadwork Jewelry','Concho Belts & Buckles'] },
  { slug: 'weavings',       label: 'Weavings & Textiles', desc: 'Navajo (Diné) rugs, weavings, and Native textiles from known weavers and regions.',                                                                      cats: ['Navajo Rugs','Navajo Weavings','Blankets & Textiles'] },
  { slug: 'baskets',        label: 'Baskets',           desc: 'Hand-woven Native American baskets from Southwest, California, Great Basin, and Plateau traditions.',                                                     cats: ['Baskets'] },
  { slug: 'carvings',       label: 'Carvings & Fetishes', desc: 'Hopi katsina carvings, Zuni fetishes, and other Native stone and wood carvings.',                                                                       cats: ['Katsina Carvings','Fetishes & Carvings'] },
  { slug: 'paintings',      label: 'Paintings & Prints', desc: 'Paintings, drawings, and prints by Native American artists.',                                                                                              cats: ['Paintings','Prints & Drawings'] },
  { slug: 'beadwork',       label: 'Beadwork',          desc: 'Beadwork and quillwork by Native American artists.',                                                                                                        cats: ['Beadwork'] },
];

// Individual listing page — crawlable, OG-tagged, links to marketplace
// Supports both /listing/:id and /listing/:id-slug (slug is ignored, id drives the lookup)
app.get('/listing/:idslug', (req, res) => {
  try {
    // Extract the UUID portion (first segment before any hyphen that follows a UUID pattern)
    // UUIDs are 36 chars; if the param is longer, the id is the first 36 chars
    const param = req.params.idslug;
    const id = param.length > 36 ? param.slice(0, 36) : param;
    const listing = db.prepare("SELECT * FROM listings WHERE id=? AND status='approved'").get(id);
    if (!listing) return res.status(404).send('<h1>Listing not found</h1>');

    // Redirect bare /listing/:id to canonical slug URL (301 for SEO)
    const canonicalSlug = `${listing.id}-${slugify(listing.title)}`;
    if (param !== canonicalSlug) {
      return res.redirect(301, `${SITE_URL}/listing/${canonicalSlug}`);
    }
    const photos = JSON.parse(listing.photos || '[]');
    const price  = (listing.price / 100).toFixed(2);
    const photo  = photos[0] ? `${SITE_URL}${photos[0]}` : `${SITE_URL}/icon-512.png`;
    const title  = `${listing.title} | Heirloom Trades`;
    const desc   = listing.description
      ? listing.description.slice(0, 160)
      : `${listing.category} for $${price}. ${listing.condition} condition. Buy on Heirloom Trades, a Native American art resale marketplace with reviewed listings and insured shipping.`;
    const keywords = [listing.title, listing.category, listing.condition, ...(listing.keywords || '').split(',').map(k => k.trim()).filter(Boolean)].join(', ');
    const canonicalUrl = `${SITE_URL}/listing/${listing.id}-${slugify(listing.title)}`;

    res.setHeader('Content-Type', 'text/html');
    res.send(`<!doctype html>
<html lang="en">
<head><link rel="stylesheet" href="/wm.css">
  <meta charset="UTF-8"><link rel="stylesheet" href="/brand.css"><link rel="icon" type="image/png" sizes="32x32" href="/icon-32.png"><link rel="icon" type="image/png" sizes="192x192" href="/icon-192.png"><link rel="shortcut icon" href="/favicon.ico"><link rel="apple-touch-icon" href="/icon-180.png">
  <meta name="viewport" content="width=device-width, initial-scale=1.0, viewport-fit=cover">
  <title>${title}</title>
  <meta name="description" content="${desc}">
  <meta name="keywords" content="${keywords}">
  <link rel="canonical" href="${canonicalUrl}">
  <meta property="og:type" content="product">
  <meta property="og:title" content="${listing.title}">
  <meta property="og:description" content="${desc}">
  <meta property="og:image" content="${photo}">
  <meta property="og:image:width" content="1200">
  <meta property="og:image:height" content="630">
  <meta property="og:url" content="${canonicalUrl}">
  <meta property="og:site_name" content="Heirloom">
  <meta property="product:price:amount" content="${price}">
  <meta property="product:price:currency" content="USD">
  <meta name="twitter:card" content="summary_large_image">
  <meta name="twitter:title" content="${listing.title}">
  <meta name="twitter:description" content="${desc}">
  <meta name="twitter:image" content="${photo}">
  <script type="application/ld+json">${JSON.stringify({
    "@context": "https://schema.org",
    "@type": "BreadcrumbList",
    "itemListElement": [
      { "@type": "ListItem", "position": 1, "name": "Heirloom", "item": SITE_URL },
      { "@type": "ListItem", "position": 2, "name": listing.category || "Gear", "item": (() => { const g = CATEGORY_GROUPS.find(g => g.cats.includes(listing.category)); return g ? `${SITE_URL}/gear/${g.slug}` : `${SITE_URL}/marketplace`; })() },
      { "@type": "ListItem", "position": 3, "name": listing.title, "item": canonicalUrl }
    ]
  })}</script>
  <script type="application/ld+json">${JSON.stringify({
    "@context": "https://schema.org",
    "@type": "Product",
    "name": listing.title,
    "description": listing.description || desc,
    "image": photos.map(p => `${SITE_URL}${p}`),
    "brand": { "@type": "Brand", "name": "Heirloom" },
    "offers": {
      "@type": "Offer",
      "priceCurrency": "USD",
      "price": price,
      "availability": "https://schema.org/InStock",
      "url": canonicalUrl,
      "seller": { "@type": "Organization", "name": "Heirloom" },
      "itemCondition": listing.condition === 'New' ? "https://schema.org/NewCondition" : "https://schema.org/UsedCondition"
    },
    "keywords": keywords
  })}</script>
  <link rel="stylesheet" href="https://fonts.googleapis.com/css2?family=Fraunces:opsz,wght@9..144,300;9..144,600&family=Italiana&display=swap">
  <style>
    *{box-sizing:border-box;margin:0;padding:0}
    body{background:#1B1613;color:#f0f0f0;font-family:'Fraunces',Georgia,serif;font-weight:300;min-height:100vh}
    /* Nav */
    .nav{background:#1B1613;border-bottom:2px solid #222;padding:0 24px;height:56px;display:flex;align-items:center;justify-content:space-between;position:sticky;top:0;z-index:10}
    .nav-logo{font-size:20px;font-weight:700;text-decoration:none;color:#fff;letter-spacing:-0.5px}
    .nav-logo span{color:#C8613F}
    .nav-cta{background:#C8613F;color:#fff;border:none;padding:8px 18px;border-radius:6px;font-family:inherit;font-size:11px;font-weight:600;letter-spacing:.25em;text-transform:uppercase;cursor:pointer;text-decoration:none;border-radius:0!important}
    body{background:#2A2724!important;color:#EDE6D8}
    .nav{background:#2A2724!important;border-bottom:1px solid rgba(255,255,255,.1)!important;height:64px!important}
    .nav-cta{background:#CDB68B!important;color:#1d1a17!important}
    .hero h1,.listing-title{font-family:'Italiana','Fraunces',serif;font-weight:400;text-transform:uppercase;letter-spacing:.04em}
    .hero h1{font-size:clamp(32px,5vw,52px)!important}
    .listing-price,.card-price{color:#CDB68B!important}
    .card,.badge,.cat-tag,.cat-link{border-radius:0!important;background:#211F1C!important;border-color:rgba(255,255,255,.1)!important}
    .card-img,.gallery-main{border-radius:0!important}
    .cta-btn{background:#CDB68B!important;color:#1d1a17!important;border-radius:0!important;letter-spacing:.2em;text-transform:uppercase;font-size:12px!important}
    footer,.other-cats h2{color:#a79f90!important}
    /* Content */
    .container{max-width:800px;margin:0 auto;padding:32px 20px 80px}
    /* Photo gallery */
    .gallery{margin-bottom:28px}
    .gallery-main{width:100%;aspect-ratio:4/3;object-fit:cover;border-radius:10px;background:#111;display:block}
    .gallery-thumbs{display:flex;gap:8px;margin-top:8px;overflow-x:auto}
    .gallery-thumbs img{width:72px;height:72px;object-fit:cover;border-radius:6px;cursor:pointer;border:2px solid transparent;flex-shrink:0;transition:border-color .15s}
    .gallery-thumbs img.active{border-color:#C8613F}
    /* Info */
    .listing-title{font-size:22px;font-weight:700;line-height:1.3;margin-bottom:10px}
    .listing-price{font-size:36px;font-weight:700;color:#C8613F;margin-bottom:14px}
    .listing-badges{display:flex;flex-wrap:wrap;gap:8px;margin-bottom:20px}
    .badge{background:#1a1a1a;border:1px solid #333;border-radius:20px;padding:5px 12px;font-size:12px;color:#aaa}
    .section-label{font-size:11px;font-weight:700;letter-spacing:1px;color:#666;text-transform:uppercase;margin-bottom:8px;margin-top:24px}
    .desc-text{font-size:14px;line-height:1.8;color:#ccc;font-family:system-ui,sans-serif}
    .keywords-list{font-size:12px;color:#555;line-height:1.8;font-family:system-ui,sans-serif}
    /* CTA */
    .cta-bar{margin-top:32px;border-top:1px solid #222;padding-top:24px}
    .cta-btn{display:block;width:100%;background:#C8613F;color:#fff;text-align:center;padding:16px;border-radius:8px;font-family:inherit;font-size:16px;font-weight:700;text-decoration:none;letter-spacing:0.3px}
    .cta-sub{text-align:center;font-size:12px;color:#555;margin-top:10px}
    /* Seller */
    .seller-row{display:flex;align-items:center;gap:10px;padding:14px 0;border-top:1px solid #1a1a1a;margin-top:16px}
    .seller-avatar{width:36px;height:36px;border-radius:50%;background:#222;border:1px solid #333;display:flex;align-items:center;justify-content:center;font-size:16px;flex-shrink:0}
    .seller-name{font-size:14px;color:#aaa}
    @media(min-width:640px){
      .layout{display:grid;grid-template-columns:1fr 1fr;gap:32px;align-items:start}
      .gallery{margin-bottom:0}
    }
  </style>
</head>
<body>
<nav class="nav">
  <a style="display:flex;align-items:center;gap:10px" class="nav-logo hl" href="${SITE_URL}" aria-label="Heirloom Trades"><img class="hl-m" src="/logo-mark.svg" alt=""><span class="hl-w"><b>HEIRLOOM</b><i>TRADES</i></span></a>
  <div style="display:flex;gap:8px;align-items:center;">
    <a href="${SITE_URL}/about" style="color:#aaa;text-decoration:none;font-size:13px;">About</a>
    <a href="${SITE_URL}/blog" style="color:#aaa;text-decoration:none;font-size:13px;">Journal</a>
    <a class="nav-cta" href="${SITE_URL}/marketplace">Shop the collection</a>
  </div>
</nav>
<div class="container">
  <div class="layout">
    <div class="gallery">
      ${photos[0] ? `<div class="wm"><img class="gallery-main" id="mainPhoto" src="${SITE_URL}${photos[0]}" alt="${listing.title} - ${listing.condition} condition - $${price}"></div>` : `<div class="gallery-main" style="display:flex;align-items:center;justify-content:center;font-size:48px;">◉</div>`}
      ${photos.length > 1 ? `<div class="gallery-thumbs">${photos.map((p, i) => `<img src="${SITE_URL}${p}" class="${i===0?'active':''}" onclick="setPhoto('${SITE_URL}${p}',this)" alt="${listing.title} photo ${i+1}">`).join('')}</div>` : ''}
    </div>
    <div class="info">
      <h1 class="listing-title">${listing.title}</h1>
      <div class="listing-price">$${price}</div>
      <div class="listing-badges">
        ${listing.category ? `<span class="badge">${listing.category}</span>` : ''}
        ${listing.size ? `<span class="badge">${listing.size}</span>` : ''}
        <span class="badge">${listing.condition} condition</span>
      </div>
      ${listing.description ? `<div class="section-label">Description</div><div class="desc-text">${listing.description.replace(/\n/g,'<br>')}</div>` : ''}
      ${recordHtml(listing)}
      <div class="seller-row">
        <div class="seller-avatar">🧑</div>
        <div class="seller-name">Sold by <strong>${listing.seller_name}</strong></div>
      </div>
      <div class="cta-bar">
        <a class="cta-btn" href="${SITE_URL}/marketplace#${listing.id}">Buy on Heirloom →</a>
        <div class="cta-sub">Secure checkout · Ships insured for $${(insuredValueFor(listing.price) / 100).toFixed(2)}${needsSignature(listing.price, listing.category) ? ' · Signature on delivery' : ''} · Maker and provenance details are seller-stated</div>
      </div>
      ${(() => { const g = CATEGORY_GROUPS.find(g => g.cats.includes(listing.category)); return g ? `<div style="margin-top:24px;padding-top:16px;border-top:1px solid #1a1a1a;font-size:12px;color:#555;">Browse more <a href="${SITE_URL}/gear/${g.slug}" style="color:#C8613F;text-decoration:none;">${g.label}</a> for sale on Heirloom</div>` : ''; })()}
      ${keywords ? `<div class="section-label" style="margin-top:28px">Tags</div><div class="keywords-list">${keywords}</div>` : ''}
    </div>
  </div>
</div>
<script>
function setPhoto(src, el){
  document.getElementById('mainPhoto').src=src;
  document.querySelectorAll('.gallery-thumbs img').forEach(t=>t.classList.remove('active'));
  el.classList.add('active');
}
</script>
</body>
</html>`);
  } catch(err) { res.status(500).send('Error loading listing'); }
});

// ── CATEGORY LANDING PAGES ─────────────────────────────────────────────────
app.get('/gear/:categorySlug', (req, res) => {
  const group = CATEGORY_GROUPS.find(g => g.slug === req.params.categorySlug);
  if (!group) return res.status(404).send('<h1>Category not found</h1>');

  const placeholders = group.cats.map(() => '?').join(',');
  const listings = db.prepare(
    `SELECT id, title, category, condition, price, photos, description FROM listings WHERE status='approved' AND category IN (${placeholders}) ORDER BY created_at DESC LIMIT 60`
  ).all(...group.cats);

  const canonicalUrl = `${SITE_URL}/gear/${group.slug}`;
  const listingCards = listings.map(l => {
    const photos = JSON.parse(l.photos || '[]');
    const photo = photos[0] ? `${SITE_URL}${photos[0]}` : null;
    const price = (l.price / 100).toFixed(2);
    const slug = `${l.id}-${slugify(l.title)}`;
    return `<a href="${SITE_URL}/listing/${slug}" class="card">
      <div class="card-img">${photo ? `<img src="${photo}" alt="${l.title}" loading="lazy">` : '<div class="no-img">◉</div>'}</div>
      <div class="card-body">
        <div class="card-title">${l.title}</div>
        <div class="card-meta">${l.condition} · ${l.category}</div>
        <div class="card-price">$${price}</div>
      </div>
    </a>`;
  }).join('');

  const itemListSchema = listings.map((l, i) => ({
    '@type': 'ListItem',
    position: i + 1,
    url: `${SITE_URL}/listing/${l.id}-${slugify(l.title)}`,
    name: l.title
  }));

  res.setHeader('Content-Type', 'text/html');
  res.send(`<!doctype html>
<html lang="en">
<head>
  <meta charset="UTF-8"><link rel="stylesheet" href="/brand.css"><link rel="icon" type="image/png" sizes="32x32" href="/icon-32.png"><link rel="icon" type="image/png" sizes="192x192" href="/icon-192.png"><link rel="shortcut icon" href="/favicon.ico"><link rel="apple-touch-icon" href="/icon-180.png">
  <meta name="viewport" content="width=device-width, initial-scale=1.0, viewport-fit=cover">
  <title>${group.label} for Sale | Native American Art Resale | Heirloom Trades</title>
  <meta name="description" content="${group.desc} Reviewed listings with seller-stated maker details and insured shipping on Heirloom Trades.">
  <link rel="canonical" href="${canonicalUrl}">
  <meta property="og:type" content="website">
  <meta property="og:title" content="${group.label} for Sale | Heirloom Trades">
  <meta property="og:description" content="${group.desc}">
  <meta property="og:image" content="${SITE_URL}/og-image.png">
  <meta name="twitter:card" content="summary_large_image">
  <meta property="og:url" content="${canonicalUrl}">
  <meta property="og:site_name" content="Heirloom">
  <script type="application/ld+json">${JSON.stringify({
    '@context': 'https://schema.org',
    '@type': 'CollectionPage',
    name: `${group.label} for Sale`,
    description: group.desc,
    url: canonicalUrl,
    breadcrumb: {
      '@type': 'BreadcrumbList',
      itemListElement: [
        { '@type': 'ListItem', position: 1, name: 'Heirloom', item: SITE_URL },
        { '@type': 'ListItem', position: 2, name: 'Marketplace', item: `${SITE_URL}/marketplace` },
        { '@type': 'ListItem', position: 3, name: group.label, item: canonicalUrl }
      ]
    },
    mainEntity: { '@type': 'ItemList', itemListElement: itemListSchema }
  })}</script>
  <link rel="stylesheet" href="https://fonts.googleapis.com/css2?family=Fraunces:opsz,wght@9..144,300;9..144,600&family=Italiana&display=swap">
  <style>
    *{box-sizing:border-box;margin:0;padding:0}
    body{background:#1B1613;color:#f0f0f0;font-family:'Fraunces',Georgia,serif;font-weight:300;min-height:100vh}
    .nav{background:#1B1613;border-bottom:2px solid #222;padding:0 24px;height:56px;display:flex;align-items:center;justify-content:space-between;position:sticky;top:0;z-index:10}
    .nav-logo{font-size:20px;font-weight:700;text-decoration:none;color:#fff}
    .nav-logo span{color:#C8613F}
    .nav-cta{background:#C8613F;color:#fff;border:none;padding:8px 18px;border-radius:6px;font-family:inherit;font-size:11px;font-weight:600;letter-spacing:.25em;text-transform:uppercase;cursor:pointer;text-decoration:none;border-radius:0!important}
    body{background:#2A2724!important;color:#EDE6D8}
    .nav{background:#2A2724!important;border-bottom:1px solid rgba(255,255,255,.1)!important;height:64px!important}
    .nav-cta{background:#CDB68B!important;color:#1d1a17!important}
    .hero h1,.listing-title{font-family:'Italiana','Fraunces',serif;font-weight:400;text-transform:uppercase;letter-spacing:.04em}
    .hero h1{font-size:clamp(32px,5vw,52px)!important}
    .listing-price,.card-price{color:#CDB68B!important}
    .card,.badge,.cat-tag,.cat-link{border-radius:0!important;background:#211F1C!important;border-color:rgba(255,255,255,.1)!important}
    .card-img,.gallery-main{border-radius:0!important}
    .cta-btn{background:#CDB68B!important;color:#1d1a17!important;border-radius:0!important;letter-spacing:.2em;text-transform:uppercase;font-size:12px!important}
    footer,.other-cats h2{color:#a79f90!important}
    .hero{padding:40px 24px 32px;max-width:1100px;margin:0 auto}
    .hero h1{font-size:28px;font-weight:700;margin-bottom:10px}
    .hero p{color:#999;font-size:14px;line-height:1.7;font-family:system-ui,sans-serif;max-width:600px}
    .cats{display:flex;flex-wrap:wrap;gap:6px;margin-top:16px}
    .cat-tag{background:#1a1a1a;border:1px solid #333;border-radius:20px;padding:4px 12px;font-size:12px;color:#aaa}
    .container{max-width:1100px;margin:0 auto;padding:0 24px 80px}
    .count{font-size:13px;color:#666;margin-bottom:20px}
    .grid{display:grid;grid-template-columns:repeat(auto-fill,minmax(240px,1fr));gap:16px}
    .card{background:#111;border:1px solid #222;border-radius:10px;overflow:hidden;text-decoration:none;color:inherit;display:block;transition:border-color .15s}
    .card:hover{border-color:#C8613F}
    .card-img{aspect-ratio:4/3;background:#1a1a1a;overflow:hidden}
    .card-img img{width:100%;height:100%;object-fit:cover}
    .no-img{width:100%;height:100%;display:flex;align-items:center;justify-content:center;font-size:2.5rem}
    .card-body{padding:12px 14px 16px}
    .card-title{font-size:13px;font-weight:700;margin-bottom:4px;line-height:1.4}
    .card-meta{font-size:11px;color:#666;margin-bottom:6px}
    .card-price{font-size:18px;font-weight:700;color:#C8613F}
    .empty{text-align:center;padding:80px 24px;color:#555}
    .other-cats{max-width:1100px;margin:0 auto;padding:0 24px 60px}
    .other-cats h2{font-size:16px;font-weight:700;margin-bottom:16px;color:#888}
    .cat-links{display:flex;flex-wrap:wrap;gap:8px}
    .cat-link{background:#111;border:1px solid #222;border-radius:8px;padding:8px 16px;font-size:13px;text-decoration:none;color:#ccc;transition:border-color .15s}
    .cat-link:hover{border-color:#C8613F;color:#fff}
    footer{border-top:1px solid #1a1a1a;padding:24px;text-align:center;color:#555;font-size:12px}
  </style>
</head>
<body>
<nav class="nav">
  <a style="display:flex;align-items:center;gap:10px" class="nav-logo hl" href="${SITE_URL}" aria-label="Heirloom Trades"><img class="hl-m" src="/logo-mark.svg" alt=""><span class="hl-w"><b>HEIRLOOM</b><i>TRADES</i></span></a>
  <a class="nav-cta" href="${SITE_URL}/marketplace">Shop the collection</a>
</nav>
<div class="hero">
  <h1>${group.label} for Sale</h1>
  <p>${group.desc}</p>
  <div class="cats">${group.cats.map(c => `<span class="cat-tag">${c}</span>`).join('')}</div>
</div>
<div class="container">
  <div class="count">${listings.length} listing${listings.length !== 1 ? 's' : ''} available</div>
  ${listings.length ? `<div class="grid">${listingCards}</div>` : '<div class="empty"><h2>No listings yet in this category</h2><p>Check back soon or <a href="/sell-your-gear" style="color:#C8613F">consign a piece</a>.</p></div>'}
</div>
<div class="other-cats">
  <h2>Browse Other Categories</h2>
  <div class="cat-links">${CATEGORY_GROUPS.filter(g => g.slug !== group.slug).map(g => `<a class="cat-link" href="${SITE_URL}/gear/${g.slug}">${g.label}</a>`).join('')}</div>
</div>
<div class="other-cats">
  <h2>Guides</h2>
  <div class="cat-links">${[
    ['types-of-native-american-art','Types of Native American art'],
    ['how-native-american-art-is-priced','How it is priced'],
    ['buying-native-american-art-legally','Buying legally'],
    ['how-to-buy-native-american-pottery','Buying pottery'],
    ['how-to-buy-a-navajo-rug','Buying a rug'],
    ['native-american-jewelry-guide','Jewelry guide']
  ].map(([s,t]) => `<a class="cat-link" href="${SITE_URL}/blog/${s}">${t}</a>`).join('')}</div>
</div>
<footer>© Heirloom Trades · <a href="${SITE_URL}/marketplace" style="color:#C8613F">Collection</a> · <a href="${SITE_URL}/blog" style="color:#C8613F">Journal</a> · <a href="${SITE_URL}/sell-your-gear" style="color:#C8613F">Consign a piece</a></footer>
</body>
</html>`);
});

// Blog posts for the sitemap (generated into blog/posts.json)
let BLOG_POSTS = [];
try { BLOG_POSTS = JSON.parse(fs.readFileSync(path.join(__dirname, 'blog', 'posts.json'), 'utf8')); } catch (e) { BLOG_POSTS = []; }

// Sitemap — includes all active listings + category pages
app.get('/sitemap.xml', (req, res) => {
  try {
    const listings = db.prepare("SELECT id, title, created_at FROM listings WHERE status='approved' ORDER BY created_at DESC LIMIT 1000").all();
    const urls = [
      { loc: SITE_URL, priority: '1.0', changefreq: 'daily' },
      { loc: `${SITE_URL}/marketplace`, priority: '0.9', changefreq: 'hourly' },
      { loc: `${SITE_URL}/sell-your-gear`, priority: '0.8', changefreq: 'monthly' },
      { loc: `${SITE_URL}/about`, priority: '0.5', changefreq: 'monthly' },
      { loc: `${SITE_URL}/blog`, priority: '0.8', changefreq: 'weekly' },
      { loc: `${SITE_URL}/shops`, priority: '0.7', changefreq: 'weekly' },
      { loc: `${SITE_URL}/for-shops`, priority: '0.7', changefreq: 'monthly' },
      { loc: `${SITE_URL}/wanted`, priority: '0.6', changefreq: 'monthly' },
      { loc: `${SITE_URL}/stories`, priority: '0.6', changefreq: 'weekly' },
      { loc: `${SITE_URL}/share-art`, priority: '0.6', changefreq: 'monthly' },
      { loc: `${SITE_URL}/collections`, priority: '0.6', changefreq: 'weekly' },
      ...db.prepare("SELECT slug FROM collections WHERE visibility='public'").all().map(r => ({ loc: `${SITE_URL}/c/${r.slug}`, priority: '0.5', changefreq: 'weekly' })),
      ...db.prepare("SELECT slug FROM art_stories WHERE status='approved'").all().map(r => ({ loc: `${SITE_URL}/stories/${r.slug}`, priority: '0.5', changefreq: 'monthly' })),
      ...db.prepare("SELECT slug FROM shop_accounts WHERE COALESCE(status,'active')='active'").all().map(s => ({ loc: `${SITE_URL}/shop/${s.slug}`, priority: '0.7', changefreq: 'daily' })),
      ...BLOG_POSTS.map(p => ({ loc: `${SITE_URL}/blog/${p.slug}`, lastmod: p.date, priority: '0.7', changefreq: 'monthly' })),
      ...CATEGORY_GROUPS.map(g => ({
        loc: `${SITE_URL}/gear/${g.slug}`,
        priority: '0.8',
        changefreq: 'daily'
      })),
      ...listings.map(l => ({
        loc: `${SITE_URL}/listing/${l.id}-${slugify(l.title)}`,
        lastmod: l.created_at.replace(' ', 'T').split('T')[0],
        priority: '0.7',
        changefreq: 'weekly'
      }))
    ];
    res.setHeader('Content-Type', 'application/xml');
    res.send(`<?xml version="1.0" encoding="UTF-8"?>
<urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">
${urls.map(u => `  <url>
    <loc>${u.loc}</loc>
    ${u.lastmod ? `<lastmod>${u.lastmod}</lastmod>` : ''}
    <changefreq>${u.changefreq}</changefreq>
    <priority>${u.priority}</priority>
  </url>`).join('\n')}
</urlset>`);
  } catch(err) { res.status(500).send('Sitemap error'); }
});

// Robots.txt
app.get('/robots.txt', (req, res) => {
  res.setHeader('Content-Type', 'text/plain');
  res.send(`User-agent: *\nAllow: /\nDisallow: /admin\nDisallow: /admin/\nDisallow: /seller\nDisallow: /seller/\nDisallow: /api/\nDisallow: /uploads/\nDisallow: /sell\nDisallow: /dashboard\nSitemap: ${SITE_URL}/sitemap.xml\n`);
});

// ── SHOP CONSIGNMENT ─────────────────────────────────────────────────────────
// Admin creates shop accounts; shops get login + public storefront at /shop/:slug
// Fee structure: 65% seller / 35% platform (no CCX program for shops)

// POST /admin/shops/create — create a shop seller account and send magic link
app.post('/admin/shops/create', async (req, res) => {
  const key = req.headers['x-admin-key'] || req.query.key;
  if (key !== process.env.ADMIN_KEY) return res.status(401).json({ error: 'Unauthorized' });

  const { shop_name, slug, contact_name, contact_email,
          ship_name, ship_street1, ship_city, ship_state, ship_zip, ship_phone } = req.body;

  if (!shop_name || !slug || !contact_name || !contact_email) {
    return res.status(400).json({ error: 'shop_name, slug, contact_name, contact_email required' });
  }

  // Validate slug
  if (!/^[a-z0-9-]+$/.test(slug)) {
    return res.status(400).json({ error: 'slug must be lowercase letters, numbers, and hyphens only' });
  }

  // Check slug uniqueness
  const existing = db.prepare('SELECT id FROM shop_accounts WHERE slug = ?').get(slug);
  if (existing) return res.status(409).json({ error: 'Slug already taken' });

  const shopId = uuidv4();
  db.prepare(`
    INSERT INTO shop_accounts (id, shop_name, slug, contact_name, contact_email,
      ship_name, ship_street1, ship_city, ship_state, ship_zip, ship_phone)
    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
  `).run(shopId, shop_name, slug, contact_name, contact_email,
    ship_name || null, ship_street1 || null, ship_city || null,
    ship_state || null, ship_zip || null, ship_phone || null);

  // Create seller_session with account_type = 'shop'
  const sessionToken = uuidv4();
  db.prepare(`
    INSERT INTO seller_sessions (id, token, email, created_at, used, account_type, shop_slug)
    VALUES (?, ?, ?, datetime('now'), 1, 'shop', ?)
  `).run(uuidv4(), sessionToken, contact_email, slug);

  const loginLink = `${SITE_URL}/sell?token=${sessionToken}`;

  // Send welcome email
  try {
    await sendPartnerWelcome({ to: contact_email, recipientName: contact_name, entityName: shop_name, entityType: 'shop', loginLink });
  } catch(e) {
    console.error('[shop/create] welcome email failed:', e.message);
  }

  res.json({
    ok: true,
    shop_id: shopId,
    slug,
    storefront: `${SITE_URL}/shop/${slug}`,
    login_link: loginLink
  });
});

// GET /admin/shops — list all shop accounts
app.get('/admin/shops', (req, res) => {
  const key = req.headers['x-admin-key'] || req.query.key;
  if (key !== process.env.ADMIN_KEY) return res.status(401).json({ error: 'Unauthorized' });

  const shops = db.prepare(`
    SELECT sa.*, COUNT(l.id) as listing_count,
           COALESCE(SUM(CASE WHEN s.status IN ('paid_out','delivered') THEN s.amount ELSE 0 END) / 100.0, 0) as total_sold
    FROM shop_accounts sa
    LEFT JOIN seller_sessions ss ON ss.shop_slug = sa.slug AND ss.account_type = 'shop'
    LEFT JOIN listings l ON l.seller_email = ss.email
    LEFT JOIN sales s ON s.listing_id = l.id
    GROUP BY sa.id
    ORDER BY sa.created_at DESC
  `).all();

  res.set('Access-Control-Allow-Origin', '*');
  res.json({ shops });
});

// GET /shop/:slug/data — public JSON for shop storefront
app.get('/shop/:slug/data', (req, res) => {
  const { slug } = req.params;
  const shop = db.prepare('SELECT * FROM shop_accounts WHERE slug = ?').get(slug);
  if (!shop) return res.status(404).json({ error: 'Shop not found' });

  const session = db.prepare('SELECT email FROM seller_sessions WHERE shop_slug = ? AND account_type = ?').get(slug, 'shop');
  const listings = session
    ? db.prepare(`
        SELECT l.id, l.title, l.description, l.price, l.condition, l.category,
               l.size, l.weight_oz, l.photos, l.created_at
        FROM listings l
        WHERE l.seller_email = ? AND l.status = 'approved'
        ORDER BY l.created_at DESC
      `).all(session.email)
    : [];

  // Parse photos JSON and build canonical slug for SEO links
  const formattedListings = listings.map(l => ({
    ...l,
    price_cents: l.price,
    price: l.price / 100,
    images: (() => { try { return JSON.parse(l.photos || '[]'); } catch(e) { return []; } })(),
    canonical_slug: `${l.id}-${slugify(l.title)}`
  }));

  res.json({
    shop: {
      name: shop.shop_name,
      slug: shop.slug,
      contact_name: shop.contact_name,
    },
    listings: formattedListings,
    count: formattedListings.length
  });
});

// GET /shop/:slug — public shop storefront HTML
app.get('/shop-legacy/:slug', (req, res) => {
  const { slug } = req.params;
  const shop = db.prepare('SELECT * FROM shop_accounts WHERE slug = ?').get(slug);
  if (!shop) return res.status(404).send('<h1>Shop not found</h1>');

  const html = `<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="UTF-8"><link rel="stylesheet" href="/brand.css"><link rel="icon" type="image/png" sizes="32x32" href="/icon-32.png"><link rel="icon" type="image/png" sizes="192x192" href="/icon-192.png"><link rel="shortcut icon" href="/favicon.ico"><link rel="apple-touch-icon" href="/icon-180.png">
  <meta name="viewport" content="width=device-width, initial-scale=1.0">
  <title>${shop.shop_name} | Heirloom Trades</title>
  <meta name="description" content="Pre-owned Native American art from ${shop.shop_name} on Heirloom Trades. Insured shipping. Maker and provenance details are seller-stated.">
  <link rel="canonical" href="${SITE_URL}/shop/${shop.slug}">
  <meta property="og:type" content="website">
  <meta property="og:title" content="${shop.shop_name} on Heirloom Trades">
  <meta property="og:description" content="Pre-owned Native American art from ${shop.shop_name} on Heirloom Trades. Insured shipping. Maker and provenance details are seller-stated.">
  <meta property="og:url" content="${SITE_URL}/shop/${shop.slug}">
  <meta property="og:site_name" content="Heirloom">
  <script type="application/ld+json">${JSON.stringify({
    '@context': 'https://schema.org',
    '@type': 'LocalBusiness',
    name: shop.shop_name,
    url: `${SITE_URL}/shop/${shop.slug}`,
    description: `Pre-owned Native American art from ${shop.shop_name}, sold on Heirloom Trades.`,
    ...(shop.ship_city && shop.ship_state ? { address: { '@type': 'PostalAddress', addressLocality: shop.ship_city, addressRegion: shop.ship_state, addressCountry: 'US' } } : {}),
    sameAs: [`${SITE_URL}/shop/${shop.slug}`]
  })}</script>
  <style>
    *, *::before, *::after { box-sizing: border-box; margin: 0; padding: 0; }
    :root {
      --bg: #f9f7f4; --surface: #ffffff; --fg: #1a1a18; --muted: #6b6b68;
      --accent: #C8613F; --border: #e8e5e0; --radius: 10px;
      font-family: -apple-system, BlinkMacSystemFont, 'Segoe UI', sans-serif;
    }
    body { background: var(--bg); color: var(--fg); min-height: 100vh; }
    header { background: var(--surface); border-bottom: 1px solid var(--border); padding: 16px 24px; display: flex; align-items: center; gap: 16px; }
    header a { text-decoration: none; color: var(--accent); font-weight: 700; font-size: 1.1rem; }
    .shop-hero { background: var(--surface); border-bottom: 1px solid var(--border); padding: 32px 24px; }
    .shop-hero h1 { font-size: 1.8rem; font-weight: 800; }
    .shop-hero p { color: var(--muted); margin-top: 6px; }
    .container { max-width: 1100px; margin: 0 auto; padding: 32px 24px; }
    .grid { display: grid; grid-template-columns: repeat(auto-fill, minmax(260px, 1fr)); gap: 20px; }
    .card { background: var(--surface); border: 1px solid var(--border); border-radius: var(--radius); overflow: hidden; transition: box-shadow 0.15s; }
    .card:hover { box-shadow: 0 4px 20px rgba(0,0,0,0.08); }
    .card a { text-decoration: none; color: inherit; display: block; }
    .card-img { aspect-ratio: 4/3; background: var(--bg); overflow: hidden; }
    .card-img img { width: 100%; height: 100%; object-fit: cover; }
    .card-img .no-img { width: 100%; height: 100%; display: flex; align-items: center; justify-content: center; font-size: 2.5rem; }
    .card-body { padding: 14px 16px 18px; }
    .card-title { font-weight: 600; font-size: 0.95rem; margin-bottom: 4px; }
    .card-meta { color: var(--muted); font-size: 0.82rem; margin-bottom: 8px; }
    .card-price { font-size: 1.1rem; font-weight: 700; color: var(--accent); }
    .badge { display: inline-block; padding: 2px 8px; border-radius: 4px; font-size: 0.75rem; font-weight: 600; background: var(--bg); color: var(--muted); border: 1px solid var(--border); margin-left: 6px; }
    .empty { text-align: center; padding: 80px 24px; color: var(--muted); }
    .empty h2 { font-size: 1.3rem; margin-bottom: 8px; }
    footer { border-top: 1px solid var(--border); padding: 24px; text-align: center; color: var(--muted); font-size: 0.85rem; }
    footer a { color: var(--accent); text-decoration: none; }
    @media (max-width: 480px) { .grid { grid-template-columns: repeat(2, 1fr); gap: 12px; } .container { padding: 16px; } }
  </style>
</head>
<body>
  <header>
    <a href="${SITE_URL}">Heirloom</a>
    <span style="color:var(--muted);font-size:0.85rem">/ ${shop.shop_name}</span>
  </header>
  <div class="shop-hero">
    <div style="max-width:1100px;margin:0 auto">
      <h1>${shop.shop_name}</h1>
      <p>Quality used outdoor gear · Verified Heirloom seller</p>
    </div>
  </div>
  <div class="container">
    <div id="listings" class="grid">
      <div class="empty"><h2>Loading gear...</h2></div>
    </div>
  </div>
  <footer>
    Powered by <a href="${SITE_URL}">Heirloom</a> · Consignment gear from ${shop.shop_name}
  </footer>
  <script>
    fetch('/shop/${slug}/data')
      .then(r => r.json())
      .then(data => {
        const container = document.getElementById('listings');
        if (!data.listings || data.listings.length === 0) {
          container.innerHTML = '<div class="empty"><h2>No listings yet</h2><p>Check back soon for gear from ${shop.shop_name}.</p></div>';
          return;
        }
        container.innerHTML = data.listings.map(l => {
          const img = l.images && l.images[0]
            ? \`<img src="\${l.images[0]}" alt="\${l.title}" loading="lazy">\`
            : '<div class="no-img">🏕️</div>';
          const cond = l.condition ? \`<span class="badge">\${l.condition}</span>\` : '';
          return \`
            <div class="card">
              <a href="/listing/\${l.canonical_slug || l.id}">
                <div class="card-img">\${img}</div>
                <div class="card-body">
                  <div class="card-title">\${l.title}\${cond}</div>
                  <div class="card-meta">\${[l.brand, l.category, l.size].filter(Boolean).join(' · ')}</div>
                  <div class="card-price">$\${(l.price_cents / 100).toFixed(2)}</div>
                </div>
              </a>
            </div>
          \`;
        }).join('');
      })
      .catch(() => {
        document.getElementById('listings').innerHTML = '<div class="empty"><h2>Could not load listings</h2><p>Please try again later.</p></div>';
      });
  </script>
</body>
</html>`;

  res.setHeader('Content-Type', 'text/html');
  res.send(html);
});

// ── HEIRLOOM SHOP STOREFRONTS ───────────────────────────────────────────────
// Profile columns (safe no-ops if they already exist)
[
  `ALTER TABLE shop_accounts ADD COLUMN bio TEXT DEFAULT NULL`,
  `ALTER TABLE shop_accounts ADD COLUMN tagline TEXT DEFAULT NULL`,
  `ALTER TABLE shop_accounts ADD COLUMN banner_url TEXT DEFAULT NULL`,
  `ALTER TABLE shop_accounts ADD COLUMN website TEXT DEFAULT NULL`,
  `ALTER TABLE shop_accounts ADD COLUMN reviewed INTEGER DEFAULT 0`
].forEach(sql => { try { db.exec(sql); } catch (e) {} });
db.exec(`
  CREATE TABLE IF NOT EXISTS shop_applications (
    id TEXT PRIMARY KEY,
    shop_name TEXT NOT NULL,
    contact_name TEXT NOT NULL,
    contact_email TEXT NOT NULL,
    city TEXT, state TEXT, website TEXT,
    shop_type TEXT, about TEXT, est_pieces TEXT,
    attested INTEGER DEFAULT 0,
    status TEXT DEFAULT 'pending',
    created_at TEXT DEFAULT (datetime('now'))
  );
`);

const escH = s => String(s == null ? '' : s).replace(/&/g,'&amp;').replace(/</g,'&lt;').replace(/>/g,'&gt;').replace(/"/g,'&quot;');
const slugifyShop = s => String(s||'').toLowerCase().replace(/[^a-z0-9]+/g,'-').replace(/^-+|-+$/g,'').slice(0,50);
const applyHits = new Map();
try { db.exec(`ALTER TABLE listing_alerts ADD COLUMN keywords TEXT DEFAULT NULL`); } catch (e) {}
try { db.exec(`ALTER TABLE shop_accounts ADD COLUMN founding_shop INTEGER DEFAULT 0`); } catch (e) {}
db.exec(`
  CREATE TABLE IF NOT EXISTS newsletter_subscribers (
    id TEXT PRIMARY KEY,
    email TEXT NOT NULL UNIQUE,
    source TEXT,
    active INTEGER DEFAULT 1,
    unsubscribe_token TEXT NOT NULL,
    created_at TEXT DEFAULT (datetime('now'))
  );
`);
const FOUNDING_SHOP_CAP = 10;
const nlHits = new Map();

// Newsletter signup
app.post('/api/newsletter', async (req, res) => {
  const ip = req.ip || 'x'; const now = Date.now();
  const hits = (nlHits.get(ip) || []).filter(t => now - t < 3600000);
  if (hits.length >= 10) return res.status(429).json({ error: 'Too many requests. Try again later.' });
  hits.push(now); nlHits.set(ip, hits);
  const b = req.body || {};
  if (b.company_site) return res.json({ ok: true }); // honeypot
  const email = String(b.email || '').trim().toLowerCase().slice(0, 200);
  if (!/^[^@\s]+@[^@\s]+\.[^@\s]+$/.test(email)) return res.status(400).json({ error: 'Please enter a valid email.' });
  const existing = db.prepare('SELECT id, active, unsubscribe_token FROM newsletter_subscribers WHERE email=?').get(email);
  let token;
  if (existing) {
    token = existing.unsubscribe_token;
    if (existing.active) return res.json({ ok: true, message: "You're already subscribed." });
    db.prepare('UPDATE newsletter_subscribers SET active=1 WHERE id=?').run(existing.id);
  } else {
    token = uuidv4();
    db.prepare('INSERT INTO newsletter_subscribers (id, email, source, unsubscribe_token) VALUES (?,?,?,?)').run(uuidv4(), email, String(b.source || '').slice(0, 60), token);
  }
  await sendEmail(email, 'Welcome to the Heirloom Journal', emailTemplate('Welcome',
    `<p style="font-size:15px;color:#1A1A14;line-height:1.7;margin:0 0 16px;">Thanks for subscribing. You'll get new arrivals and new guides on Native American art, and nothing else.</p>
     <a href="${BASE_URL}/blog" style="display:inline-block;background:#C8613F;color:white;padding:14px 28px;font-size:14px;font-weight:600;text-decoration:none;">Read the Journal →</a>
     <p style="font-size:11px;color:#aaa;margin:20px 0 0;"><a href="${BASE_URL}/newsletter/unsubscribe?token=${token}" style="color:#aaa;">Unsubscribe</a></p>`));
  res.json({ ok: true, message: "You're subscribed. Check your email." });
});
app.get('/newsletter/unsubscribe', (req, res) => {
  const token = String(req.query.token || '');
  if (token) db.prepare('UPDATE newsletter_subscribers SET active=0 WHERE unsubscribe_token=?').run(token);
  res.setHeader('Content-Type', 'text/html');
  res.send(`<!doctype html><meta name="viewport" content="width=device-width,initial-scale=1"><meta name="robots" content="noindex"><title>Unsubscribed</title><body style="margin:0;background:#2A2724;color:#EDE6D8;font-family:Georgia,serif;text-align:center;padding:80px 24px"><h1 style="font-weight:400;letter-spacing:.05em">You're unsubscribed</h1><p>You won't get the newsletter anymore.</p><p><a href="/" style="color:#CDB68B">Back to Heirloom</a></p></body>`);
});
// Admin: subscriber list (add &format=csv for a CSV export)
app.get('/admin/newsletter', (req, res) => {
  const key = req.headers['x-admin-key'] || req.query.key;
  if (key !== process.env.ADMIN_KEY) return res.status(401).json({ error: 'Unauthorized' });
  const rows = db.prepare('SELECT email, source, active, created_at FROM newsletter_subscribers ORDER BY created_at DESC').all();
  if (req.query.format === 'csv') {
    res.setHeader('Content-Type', 'text/csv');
    return res.send('email,source,active,created_at\n' + rows.map(r => [r.email, r.source || '', r.active, r.created_at].join(',')).join('\n'));
  }
  res.json({ total: rows.length, active: rows.filter(r => r.active).length, subscribers: rows });
});
app.get('/wanted', (req, res) => res.sendFile(path.join(__dirname, 'wanted.html')));

// Public: apply to open a storefront
app.post('/api/shop-apply', (req, res) => {
  const ip = req.ip || 'x';
  const now = Date.now();
  const hits = (applyHits.get(ip) || []).filter(t => now - t < 3600000);
  if (hits.length >= 5) return res.status(429).json({ error: 'Too many requests. Try again later.' });
  hits.push(now); applyHits.set(ip, hits);
  const b = req.body || {};
  if (b.company_site) return res.json({ ok: true }); // honeypot
  const shop_name = String(b.shop_name || '').trim().slice(0, 120);
  const contact_name = String(b.contact_name || '').trim().slice(0, 120);
  const contact_email = String(b.contact_email || '').trim().slice(0, 200);
  if (!shop_name || !contact_name || !/^[^@\s]+@[^@\s]+\.[^@\s]+$/.test(contact_email)) {
    return res.status(400).json({ error: 'Shop name, your name and a valid email are required.' });
  }
  if (!b.attested) return res.status(400).json({ error: 'Please confirm the truthful-description statement.' });
  db.prepare(`INSERT INTO shop_applications (id, shop_name, contact_name, contact_email, city, state, website, shop_type, about, est_pieces, attested)
    VALUES (?,?,?,?,?,?,?,?,?,?,1)`).run(uuidv4(), shop_name, contact_name, contact_email,
    String(b.city||'').slice(0,80), String(b.state||'').slice(0,40), String(b.website||'').slice(0,200),
    String(b.shop_type||'').slice(0,60), String(b.about||'').slice(0,2000), String(b.est_pieces||'').slice(0,40));
  res.json({ ok: true });
});

// Admin: list and approve applications
app.get('/admin/shop-applications', (req, res) => {
  const key = req.headers['x-admin-key'] || req.query.key;
  if (key !== process.env.ADMIN_KEY) return res.status(401).json({ error: 'Unauthorized' });
  res.json({ applications: db.prepare("SELECT * FROM shop_applications ORDER BY created_at DESC").all() });
});
app.post('/admin/shop-applications/:id/approve', async (req, res) => {
  const key = req.headers['x-admin-key'] || req.query.key;
  if (key !== process.env.ADMIN_KEY) return res.status(401).json({ error: 'Unauthorized' });
  const a = db.prepare("SELECT * FROM shop_applications WHERE id=?").get(req.params.id);
  if (!a) return res.status(404).json({ error: 'Not found' });
  let slug = slugifyShop((req.body && req.body.slug) || a.shop_name) || ('shop-' + a.id.slice(0, 6));
  if (db.prepare('SELECT id FROM shop_accounts WHERE slug=?').get(slug)) slug += '-' + a.id.slice(0, 4);
  if (db.prepare('SELECT id FROM shop_accounts WHERE contact_email=?').get(a.contact_email)) return res.status(409).json({ error: 'A shop with this email already exists' });
  const shopId = uuidv4();
  db.prepare(`INSERT INTO shop_accounts (id, shop_name, slug, contact_name, contact_email, ship_city, ship_state, website, shop_type) VALUES (?,?,?,?,?,?,?,?,?)`)
    .run(shopId, a.shop_name, slug, a.contact_name, a.contact_email, a.city || null, a.state || null, a.website || null, 'shop');
  const sessionToken = uuidv4();
  db.prepare(`INSERT INTO seller_sessions (id, token, email, created_at, used, account_type, shop_slug) VALUES (?, ?, ?, datetime('now'), 1, 'shop', ?)`)
    .run(uuidv4(), sessionToken, a.contact_email, slug);
  db.prepare("UPDATE shop_applications SET status='approved' WHERE id=?").run(a.id);
  // Founding Shop: first 10 approved shops can lock 90/10 for life and get a badge
  let founding = false;
  if (req.body && req.body.founding) {
    const n = db.prepare("SELECT COUNT(*) AS n FROM shop_accounts WHERE founding_shop=1").get().n;
    if (n < FOUNDING_SHOP_CAP) {
      db.prepare("UPDATE shop_accounts SET founding_shop=1, seller_tier='founding' WHERE id=?").run(shopId);
      founding = true;
    }
  }
  const loginLink = `${SITE_URL}/sell?token=${sessionToken}`;
  try { await sendPartnerWelcome({ to: a.contact_email, recipientName: a.contact_name, entityName: a.shop_name, entityType: 'shop', loginLink }); } catch (e) { console.error('[shop approve] email failed:', e.message); }
  res.json({ ok: true, founding, shop_id: shopId, slug, storefront: `${SITE_URL}/shop/${slug}`, profile_editor: `${SITE_URL}/shop-profile?token=${sessionToken}`, login_link: loginLink });
});

app.get('/admin/shops-review', (req, res) => {
  if (req.query.key !== process.env.ADMIN_KEY) return res.status(401).send('Unauthorized');
  res.setHeader('Content-Type', 'text/html');
  res.send(`<!doctype html><html><head><meta charset="utf-8"><link rel="stylesheet" href="/brand.css"><link rel="icon" type="image/png" sizes="32x32" href="/icon-32.png"><link rel="icon" type="image/png" sizes="192x192" href="/icon-192.png"><link rel="shortcut icon" href="/favicon.ico"><link rel="apple-touch-icon" href="/icon-180.png"><meta name="viewport" content="width=device-width,initial-scale=1"><meta name="robots" content="noindex"><title>Shops admin</title>
<style>body{font-family:system-ui,sans-serif;max-width:760px;margin:0 auto;padding:14px;color:#222}input,button{font:inherit;padding:10px;margin:4px 0}input{width:100%;box-sizing:border-box}button{cursor:pointer}.c{border:1px solid #ccc;padding:12px;margin:12px 0}.o{background:#f3f0ea;padding:10px;word-break:break-all;font-size:13px;margin-top:8px}</style></head><body>
<h2>Shops</h2>
<div class="c"><b>Quick create a shop (you)</b><input id="n" placeholder="Shop name (Heirloom Selects)"><input id="p" placeholder="Contact name"><input id="e" type="email" placeholder="Contact email"><label><input type="checkbox" id="f" checked style="width:auto"> Founding shop (90/10)</label><br><button onclick="qc()">Create and send login link</button><div id="r"></div></div>
<h3>Applications</h3><div id="l">Loading...</div>
<script>
var K=new URLSearchParams(location.search).get('key'),H={'x-admin-key':K,'Content-Type':'application/json'};
function e(s){return String(s==null?'':s).replace(/[&<>"]/g,function(c){return{'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;'}[c]})}
function out(j){return j.ok?'<div class="o">Storefront: '+e(j.storefront)+(j.founding?' (founding)':'')+'<br>Login link: '+e(j.login_link)+'<br>Profile editor: '+e(j.profile_editor)+'</div>':'<div class="o">'+e(j.error||'Failed')+'</div>'}
async function ap(id,founding,el){var r=await fetch('/admin/shop-applications/'+id+'/approve',{method:'POST',headers:H,body:JSON.stringify({founding:founding})});var j=await r.json();el.innerHTML=out(j);load()}
async function load(){var r=await fetch('/admin/shop-applications',{headers:H});if(!r.ok){document.getElementById('l').textContent='Unauthorized';return}var j=await r.json();
document.getElementById('l').innerHTML=j.applications.map(function(a){return '<div class="c"><b>'+e(a.shop_name)+'</b> ('+e(a.status||'pending')+')<br>'+e(a.contact_name)+' - '+e(a.contact_email)+'<br>'+e([a.city,a.state,a.shop_type,a.est_pieces].filter(Boolean).join(' · '))+'<p>'+e(a.about)+'</p>'+((a.status||'pending')==='pending'?'<button data-a="'+a.id+'" data-f="0">Approve</button> <button data-a="'+a.id+'" data-f="1">Approve as founding</button>':'')+'<div></div></div>'}).join('')||'None';
Array.prototype.forEach.call(document.querySelectorAll('[data-a]'),function(b){b.onclick=function(){ap(b.dataset.a,b.dataset.f==='1',b.parentNode.lastChild)}})}
async function qc(){var el=document.getElementById('r');el.textContent='Working...';
var r=await fetch('/api/shop-apply',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({shop_name:document.getElementById('n').value,contact_name:document.getElementById('p').value,contact_email:document.getElementById('e').value,attested:true})});var j=await r.json();if(!r.ok){el.textContent=j.error;return}
var l=await (await fetch('/admin/shop-applications',{headers:H})).json();var a=l.applications.filter(function(x){return x.contact_email===document.getElementById('e').value.trim()&&(x.status||'pending')==='pending'})[0];
if(!a){el.textContent='Not found';return}ap(a.id,document.getElementById('f').checked,el)}
load();
</script></body></html>`);
});
// Shop self-service profile (token = the shop's seller session token)
function shopFromToken(req) {
  const token = req.headers['x-seller-token'] || req.query.token || (req.body && req.body.token);
  if (!token) return null;
  const s = db.prepare("SELECT * FROM seller_sessions WHERE token=? AND used=1 AND account_type='shop'").get(String(token));
  if (!s) return null;
  return db.prepare('SELECT * FROM shop_accounts WHERE slug=?').get(s.shop_slug) || null;
}
app.get('/shop-profile', (req, res) => res.sendFile(path.join(__dirname, 'shop-profile.html')));
app.get('/for-shops', (req, res) => res.sendFile(path.join(__dirname, 'for-shops.html')));
app.get('/api/shop/profile', (req, res) => {
  const s = shopFromToken(req);
  if (!s) return res.status(401).json({ error: 'Invalid link' });
  res.json({ shop_name: s.shop_name, slug: s.slug, tagline: s.tagline || '', bio: s.bio || '', website: s.website || '', city: s.ship_city || '', state: s.ship_state || '', banner_url: s.banner_url || '', logo_url: s.logo_url || '', reviewed: !!s.reviewed });
});
app.put('/api/shop/profile', (req, res) => {
  const s = shopFromToken(req);
  if (!s) return res.status(401).json({ error: 'Invalid link' });
  const b = req.body || {};
  const clean = (v, n) => String(v == null ? '' : v).trim().slice(0, n) || null;
  let site = clean(b.website, 200);
  if (site && !/^https?:\/\//i.test(site)) site = 'https://' + site;
  db.prepare('UPDATE shop_accounts SET tagline=?, bio=?, website=?, ship_city=?, ship_state=? WHERE id=?')
    .run(clean(b.tagline, 140), clean(b.bio, 3000), site, clean(b.city, 80), clean(b.state, 40), s.id);
  res.json({ ok: true, storefront: `${SITE_URL}/shop/${s.slug}` });
});

// Admin: mark shop reviewed, edit profile, bulk import drafts
app.post('/admin/shops/:id/review', (req, res) => {
  const key = req.headers['x-admin-key'] || req.query.key;
  if (key !== process.env.ADMIN_KEY) return res.status(401).json({ error: 'Unauthorized' });
  db.prepare('UPDATE shop_accounts SET reviewed=? WHERE id=?').run(req.body && req.body.reviewed === false ? 0 : 1, req.params.id);
  res.json({ ok: true });
});
// Bulk import: JSON { rows: [{title, category, description, condition, price, weight_oz, photos:[/uploads/...]}] }
// Rows are created as 'pending' drafts and go through the normal review queue.
app.post('/admin/shops/:id/import', (req, res) => {
  const key = req.headers['x-admin-key'] || req.query.key;
  if (key !== process.env.ADMIN_KEY) return res.status(401).json({ error: 'Unauthorized' });
  const shop = db.prepare('SELECT * FROM shop_accounts WHERE id=?').get(req.params.id);
  if (!shop) return res.status(404).json({ error: 'Shop not found' });
  const rows = Array.isArray(req.body && req.body.rows) ? req.body.rows.slice(0, 200) : [];
  const ins = db.prepare(`INSERT INTO listings (id, seller_name, seller_email, stripe_account_id, title, category, description, condition, price, weight_oz, photos, status)
    VALUES (?,?,?,?,?,?,?,?,?,?,?, 'pending')`);
  let n = 0; const errors = [];
  db.transaction(() => {
    rows.forEach((r, i) => {
      const title = String(r.title || '').trim();
      const price = Math.round(parseFloat(r.price) * 100);
      if (!title || !(price > 0)) { errors.push(`row ${i + 1}: title and price required`); return; }
      const photos = (Array.isArray(r.photos) ? r.photos : []).filter(p => typeof p === 'string' && p.startsWith('/uploads/')).slice(0, 8);
      ins.run(uuidv4(), shop.shop_name, shop.contact_email, shop.stripe_account_id || null, title.slice(0, 200),
        String(r.category || '').slice(0, 80), String(r.description || '').slice(0, 5000), String(r.condition || 'Good').slice(0, 40),
        price, parseInt(r.weight_oz) || 0, JSON.stringify(photos));
      n++;
    });
  })();
  res.json({ ok: true, created: n, errors });
});

// Public directory of active shops
app.get('/shops', (req, res) => {
  const shops = db.prepare("SELECT slug, shop_name, tagline, ship_city, ship_state, reviewed, founding_shop FROM shop_accounts WHERE COALESCE(status,'active')='active' ORDER BY founding_shop DESC, reviewed DESC, shop_name").all();
  const items = shops.map(s => `<a class="card" href="/shop/${escH(s.slug)}"><div class="k">${s.founding_shop ? 'Founding shop' : (s.reviewed ? 'Heirloom reviewed' : 'Shop')}${s.ship_city ? ' · ' + escH(s.ship_city) + (s.ship_state ? ', ' + escH(s.ship_state) : '') : ''}</div><div class="t">${escH(s.shop_name)}</div><div class="d">${escH(s.tagline || 'Native American art on Heirloom Trades.')}</div></a>`).join('');
  res.setHeader('Content-Type', 'text/html');
  res.send(shopShell({
    title: 'Galleries, Dealers and Trading Posts | Heirloom Trades',
    desc: 'Browse galleries, dealers and trading posts selling Native American art on Heirloom Trades.',
    url: `${SITE_URL}/shops`,
    body: `<div class="wide"><div class="hero-index"><div class="eyebrow">Shops on Heirloom</div><h1>Galleries, dealers and trading posts</h1><p class="dek">Independent shops listing documented Native American art. <a href="/for-shops">Open your own storefront</a>.</p></div><div class="list"><div class="cards">${items || '<p class="dek">No shops yet.</p>'}</div></div></div>`
  }));
});

function shopShell({ title, desc, url, body, ld, image }) {
  return `<!doctype html><html lang="en"><head><meta charset="utf-8"><link rel="stylesheet" href="/brand.css"><meta name="viewport" content="width=device-width, initial-scale=1, viewport-fit=cover">
<title>${escH(title)}</title><meta name="description" content="${escH(desc)}"><link rel="canonical" href="${escH(url)}">
<meta name="theme-color" content="#2A2724"><meta property="og:type" content="website"><meta property="og:site_name" content="Heirloom Trades"><meta property="og:title" content="${escH(title)}"><meta property="og:description" content="${escH(desc)}"><meta property="og:url" content="${escH(url)}"><meta property="og:image" content="${escH(image || SITE_URL + '/og-image.png')}"><meta name="twitter:card" content="summary_large_image">
<link rel="icon" href="/favicon.ico"><link rel="apple-touch-icon" href="/icon-180.png">
<link rel="stylesheet" href="https://fonts.googleapis.com/css2?family=Fraunces:opsz,wght@9..144,300;9..144,600&family=Italiana&display=swap"><link rel="stylesheet" href="/blog/blog.css">
<style>.sh-top{padding:clamp(40px,6vw,80px) 0 24px}.sh-top .bio{max-width:44em;color:var(--mut)}.badge2{display:inline-block;border:1px solid var(--sand);color:var(--sand);font-size:10.5px;letter-spacing:.28em;text-transform:uppercase;padding:6px 12px;margin-bottom:16px}.pgrid{display:grid;grid-template-columns:repeat(auto-fill,minmax(250px,1fr));gap:clamp(14px,2vw,24px);padding:8px 0 clamp(40px,6vw,72px)}.pc{display:block;border:1px solid var(--line);background:var(--bg2);color:var(--tx);border-bottom:1px solid var(--line)}.pc:hover{border-color:var(--sand);color:var(--tx)}.pc .im{aspect-ratio:4/3;background:#1d1a17;overflow:hidden}.pc .im img{width:100%;height:100%;object-fit:cover;display:block}.pc .bd{padding:14px 16px 18px}.pc .tt{font-size:16px;line-height:1.35;margin-bottom:6px}.pc .mt{font-size:12.5px;color:var(--mut);margin-bottom:8px}.pc .pr{font-family:var(--disp);font-size:22px;color:var(--sand)}.pnote{font-size:14px;color:var(--mut);padding-bottom:40px}</style>
${ld ? `<script type="application/ld+json">${ld}</script>` : ''}</head><body>
<header class="bn"><a style="display:flex;align-items:center;gap:10px" class="lg hl" href="/" aria-label="Heirloom Trades"><img class="hl-m" src="/logo-mark.svg" alt=""><span class="hl-w"><b>HEIRLOOM</b><i>TRADES</i></span></a><nav aria-label="Main"><a href="/marketplace">Shop</a><a href="/shops">Dealers</a><a href="/collections">Collections</a><a href="/my-collection">My Collection</a><a href="/blog">Journal</a><a href="/sell-your-gear">Consign</a></nav></header>
<main>${body}</main>
<footer class="bf"><img src="/logo-monogram.svg" alt="Heirloom Trades"><div class="l"><a href="/">Home</a><a href="/marketplace">Collection</a><a href="/shops">Shops</a><a href="/blog">Journal</a><a href="/stories">Stories</a><a href="/for-shops">For shops</a><a href="/privacy">Privacy</a><a href="/terms">Terms</a></div><small>&copy; 2026 Heirloom Trades</small></footer></body></html>`;
}

// Shop storefront (server-rendered for SEO)
app.get('/shop/:slug', (req, res, next) => {
  const shop = db.prepare('SELECT * FROM shop_accounts WHERE slug = ?').get(req.params.slug);
  if (!shop || (shop.status && shop.status !== 'active')) return res.status(404).send(shopShell({ title: 'Shop not found | Heirloom Trades', desc: 'This shop was not found.', url: `${SITE_URL}/shops`, body: '<div class="wrap"><div class="ahead"><h1>Shop not found</h1><p class="dek"><a href="/shops">Browse all shops</a></p></div></div>' }));
  const sess = db.prepare("SELECT email FROM seller_sessions WHERE shop_slug = ? AND account_type = 'shop'").get(shop.slug);
  const listings = sess ? db.prepare("SELECT id, title, category, condition, price, photos FROM listings WHERE seller_email = ? AND status = 'approved' ORDER BY created_at DESC LIMIT 120").all(sess.email) : [];
  const url = `${SITE_URL}/shop/${shop.slug}`;
  const place = [shop.ship_city, shop.ship_state].filter(Boolean).join(', ');
  const cards = listings.map(l => {
    let ph = []; try { ph = JSON.parse(l.photos || '[]'); } catch (e) {}
    const slug = `${l.id}-${slugify(l.title)}`;
    return `<a class="pc" href="/listing/${slug}"><div class="im">${ph[0] ? `<img src="${escH(ph[0])}" alt="${escH(l.title)}" loading="lazy">` : ''}</div><div class="bd"><div class="tt">${escH(l.title)}</div><div class="mt">${escH([l.category, l.condition].filter(Boolean).join(' · '))}</div><div class="pr">$${(l.price / 100).toFixed(2)}</div></div></a>`;
  }).join('');
  const ld = JSON.stringify({ '@context': 'https://schema.org', '@graph': [
    { '@type': 'Store', name: shop.shop_name, url, description: shop.tagline || `${shop.shop_name} sells Native American art on Heirloom Trades.`,
      ...(shop.logo_url ? { image: shop.logo_url } : {}),
      ...(place ? { address: { '@type': 'PostalAddress', addressLocality: shop.ship_city || undefined, addressRegion: shop.ship_state || undefined, addressCountry: 'US' } } : {}),
      ...(shop.website ? { sameAs: [shop.website] } : {}) },
    { '@type': 'BreadcrumbList', itemListElement: [
      { '@type': 'ListItem', position: 1, name: 'Home', item: SITE_URL + '/' },
      { '@type': 'ListItem', position: 2, name: 'Shops', item: SITE_URL + '/shops' },
      { '@type': 'ListItem', position: 3, name: shop.shop_name, item: url } ] },
    { '@type': 'ItemList', itemListElement: listings.map((l, i) => ({ '@type': 'ListItem', position: i + 1, url: `${SITE_URL}/listing/${l.id}-${slugify(l.title)}`, name: l.title })) }
  ] }).replace(/</g, '\\u003c');
  const desc = (shop.tagline || `${shop.shop_name}${place ? ' in ' + place : ''} sells Native American art on Heirloom Trades.`) + ' Reviewed listings, seller-stated maker details and insured shipping.';
  res.setHeader('Content-Type', 'text/html');
  res.send(shopShell({
    title: `${shop.shop_name}${place ? ' | ' + place : ''} | Native American Art | Heirloom Trades`,
    desc: desc.slice(0, 300), url, ld, image: shop.banner_url || shop.logo_url || undefined,
    body: `<div class="wide"><div class="sh-top">${shop.founding_shop ? '<div class="badge2">Founding shop</div> ' : ''}${shop.reviewed ? '<div class="badge2">Heirloom reviewed shop</div>' : ''}<div class="eyebrow">${escH(place || 'Shop on Heirloom Trades')}</div><h1>${escH(shop.shop_name)}</h1>${shop.tagline ? `<p class="dek">${escH(shop.tagline)}</p>` : ''}${shop.bio ? `<p class="bio">${escH(shop.bio).replace(/\n/g, '<br>')}</p>` : ''}${shop.website ? `<p class="meta"><a href="${escH(shop.website)}" rel="noopener nofollow" target="_blank">${escH(shop.website.replace(/^https?:\/\//, ''))}</a></p>` : ''}</div>
${cards ? `<div class="pgrid">${cards}</div>` : '<p class="dek" style="padding-bottom:48px">No pieces listed yet. Check back soon.</p>'}
<p class="pnote">Maker, tribe and age details are seller-stated unless marked verified. Heirloom does not certify authenticity. <a href="/blog/buying-native-american-art-legally">How the Indian Arts and Crafts Act protects buyers</a>.</p></div>`
  }));
});

// ── SHARE YOUR ART (owner stories) ───────────────────────────────────────────
// Owners post a piece and its story. Not for sale. Reviewed before it goes public.
db.exec(`CREATE TABLE IF NOT EXISTS art_stories (
  id TEXT PRIMARY KEY, slug TEXT, owner_name TEXT, owner_email TEXT, display_name TEXT,
  title TEXT, category TEXT, story TEXT, condition TEXT, maker_name TEXT, tribe_affiliation TEXT,
  year_made TEXT, provenance TEXT, materials TEXT, dimensions TEXT, record TEXT, photos TEXT,
  open_to_sell INTEGER DEFAULT 0, status TEXT DEFAULT 'pending', review_notes TEXT,
  created_at TEXT DEFAULT (datetime('now')), approved_at TEXT)`);
const shareLimiter = rateLimit({ windowMs: 60 * 60 * 1000, max: 6, standardHeaders: true, legacyHeaders: false, message: { error: 'Too many submissions. Please try again later.' } });
app.get('/share-art', (req, res) => res.sendFile(path.join(__dirname, 'share-art.html')));
// ── COLLECTION INQUIRIES (have a collection you want us to help sell?) ───────
db.exec(`CREATE TABLE IF NOT EXISTS consign_leads (
  id TEXT PRIMARY KEY, name TEXT, email TEXT, phone TEXT, location TEXT, pieces TEXT, details TEXT,
  status TEXT DEFAULT 'new', created_at DATETIME DEFAULT CURRENT_TIMESTAMP)`);
const leadLimiter = rateLimit({ windowMs: 60 * 60 * 1000, max: 5, standardHeaders: true, legacyHeaders: false, message: { error: 'Too many messages. Please try again later.' } });
app.post('/api/collection-inquiry', leadLimiter, express.json({ limit: '50kb' }), async (req, res) => {
  try {
    const b = req.body || {};
    if (b.company_site) return res.json({ success: true });
    const c = (v, n) => String(v || '').trim().slice(0, n);
    const name = c(b.name, 120), email = c(b.email, 200).toLowerCase(), phone = c(b.phone, 40),
      location = c(b.location, 120), pieces = c(b.pieces, 80), details = c(b.details, 3000);
    if (!name || !/^[^@\s]+@[^@\s]+\.[^@\s]+$/.test(email)) return res.status(400).json({ error: 'Please enter your name and a valid email.' });
    if (details.length < 15) return res.status(400).json({ error: 'Tell us a little about what you have.' });
    const id = uuidv4();
    db.prepare('INSERT INTO consign_leads (id,name,email,phone,location,pieces,details) VALUES (?,?,?,?,?,?,?)').run(id, name, email, phone, location, pieces, details);
    await sendEmail(NOTIFY_EMAIL, `[Heirloom] Collection inquiry from ${name}`,
      `Name: ${name}\nEmail: ${email}\nPhone: ${phone || '-'}\nLocation: ${location || '-'}\nHow many pieces: ${pieces || '-'}\n\n${details}\n\nAll inquiries: ${BASE_URL}/admin/leads?key=ADMIN_KEY`);
    await sendEmail(email, 'We got your message | Heirloom Trades', emailTemplate('Thanks, we got it',
      `<p>Hi ${escH(name)},</p><p>Thank you for reaching out about your collection. A person will read your message and reply within one or two business days. Photos help: you can reply to this email with a few.</p><p>We never assert that a piece is authentic. We help you list it with what you know about it, and the buyer sees that it is seller-stated.</p><p>Heirloom Trades</p>`));
    res.json({ success: true });
  } catch (e) { console.error('collection-inquiry', e.message); res.status(500).json({ error: 'Something went wrong. Please email us instead.' }); }
});
app.get('/admin/leads', adminAuth, (req, res) => {
  const rows = db.prepare('SELECT * FROM consign_leads ORDER BY created_at DESC LIMIT 200').all();
  res.send(`<!doctype html><meta name="viewport" content="width=device-width,initial-scale=1"><meta name="robots" content="noindex"><title>Collection inquiries</title><body style="font-family:Georgia,serif;background:#F4EBDB;margin:0;padding:20px;max-width:760px;margin:auto"><h2>Collection inquiries (${rows.length})</h2>${rows.map(r => `<section style="border:1px solid #ccb;border-radius:10px;padding:14px;margin:12px 0;background:#fffbf2"><b>${escH(r.name)}</b> &middot; <a href="mailto:${escH(r.email)}">${escH(r.email)}</a> ${r.phone ? '&middot; ' + escH(r.phone) : ''}<br><small>${escH(r.location || '')} &middot; ${escH(r.pieces || '')} &middot; ${escH(r.created_at)}</small><p style="white-space:pre-wrap">${escH(r.details)}</p></section>`).join('') || '<p>None yet.</p>'}</body>`);
});

app.post('/api/share-art', shareLimiter, (req, res, next) => upload.array('photos', 6)(req, res, err => err ? res.status(400).json({ error: err.message }) : next()), (req, res) => {
  const cleanup = () => (req.files || []).forEach(f => fs.unlink(f.path, () => {}));
  const fail = (code, msg) => { cleanup(); return res.status(code).json({ error: msg }); };
  try {
    const b = req.body || {};
    if (b.company_site) return res.json({ success: true });
    const clip = (v, n) => String(v == null ? '' : v).trim().slice(0, n);
    const name = clip(b.owner_name, 80), email = clip(b.owner_email, 120).toLowerCase(), title = clip(b.title, 140);
    const story = clip(b.story, 6000), provenance = clip(b.provenance, 1500);
    if (!name || !title) return fail(400, 'Please add your name and a title for the piece.');
    if (!/^[^@\s]+@[^@\s]+\.[^@\s]+$/.test(email)) return fail(400, 'Please enter a valid email. It is never shown publicly.');
    if (story.length < 80) return fail(400, 'Tell us a little more of the story (at least a few sentences).');
    if (provenance.length < 10) return fail(400, 'Please tell us how the piece came to you. If you do not know the maker, say so.');
    if (!['1', 'true', 'on'].includes(String(b.consent))) return fail(400, 'Please confirm you own the piece and agree to share it.');
    const photos = (req.files || []).map(f => '/uploads/' + f.filename);
    if (!photos.length) return fail(400, 'Please add at least one photo.');
    const record = buildRecord(b);
    const makerGiven = b.maker_name && !/^\s*(unknown|n\/a|none|\?)?\s*$/i.test(b.maker_name);
    if (makerGiven && !record.basis) return fail(400, 'Please tell us how you know who made it.');
    if (!record.paperwork) return fail(400, 'Please select the paperwork you have, or None.');
    if (!record.repairs) return fail(400, 'Please tell us about any repairs or restoration.');
    if (record.repairs === 'yes' && !record.repair_note) return fail(400, 'Please describe the repair or restoration.');
    const blocked = screenProhibited(title, story, provenance, b.materials, record.method, record.repair_note, record.signature);
    if (blocked) return fail(400, blocked);
    const id = uuidv4();
    const slug = `${slugify(title) || 'piece'}-${id.slice(0, 6)}`;
    const display = clip(b.display_name, 60) || name.split(/\s+/)[0];
    const flags = flagClaims(title, story, provenance);
    db.prepare(`INSERT INTO art_stories (id,slug,owner_name,owner_email,display_name,title,category,story,condition,maker_name,tribe_affiliation,year_made,provenance,materials,dimensions,record,photos,open_to_sell,review_notes) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)`)
      .run(id, slug, name, email, display, title, clip(b.category, 60) || 'Other', story, clip(b.condition, 30) || null, clip(b.maker_name, 120) || null, clip(b.tribe_affiliation, 120) || null, clip(b.year_made, 40) || null, provenance, clip(b.materials, 300) || null, clip(b.dimensions, 120) || null, JSON.stringify(record), JSON.stringify(photos), ['1', 'true', 'on'].includes(String(b.open_to_sell)) ? 1 : 0, flags.length ? `Auto-flag: unverifiable claim words: ${flags.join(', ')}` : null);
    sendEmail(NOTIFY_EMAIL, `[Heirloom] Story to review: ${title}`, `From: ${name} · ${email}\nPiece: ${title}\nOpen to selling: ${b.open_to_sell ? 'yes' : 'no'}${flags.length ? `\nFLAGGED WORDS: ${flags.join(', ')}` : ''}\nReview: ${BASE_URL}/admin/stories?key=ADMIN_KEY`);
    sendEmail(email, 'We received your piece | Heirloom Trades', emailTemplate('Thank you for sharing', `<p style="font-size:15px;line-height:1.7;color:#1A1A14;">Thank you, ${escH(name.split(/\s+/)[0])}. We review every story before it goes live, usually within a few days. We will email you when it is published. Your email is never shown.</p><p style="font-size:14px;line-height:1.7;color:#555;">Want to keep all your pieces in one place? <a href="${SITE_URL}/my-collection" style="color:#C8613F;">Create a free collection</a> with AI-drafted descriptions and printable labels.</p>`));
    res.json({ success: true, message: 'Thank you. We will review your story and email you when it is live.' });
  } catch (err) { console.error('Share art error:', err); cleanup(); res.status(500).json({ error: 'Something went wrong. Please try again.' }); }
});

app.get('/stories', (req, res) => {
  const rows = db.prepare("SELECT slug, title, category, display_name, photos, story FROM art_stories WHERE status='approved' ORDER BY approved_at DESC LIMIT 200").all();
  const cards = rows.map(r => {
    let ph = []; try { ph = JSON.parse(r.photos || '[]'); } catch (e) {}
    const teaser = r.story.length > 110 ? r.story.slice(0, 110).replace(/\s+\S*$/, '') + '...' : r.story;
    return `<a class="pc" href="/stories/${escH(r.slug)}"><div class="im">${ph[0] ? `<img src="${escH(ph[0])}" alt="${escH(r.title)}" loading="lazy">` : ''}</div><div class="bd"><div class="tt">${escH(r.title)}</div><div class="mt">${escH(r.category)} · shared by ${escH(r.display_name)}</div><div class="mt">${escH(teaser)}</div></div></a>`;
  }).join('');
  res.setHeader('Content-Type', 'text/html');
  res.send(shopShell({
    title: 'Stories of Native American Art | Heirloom Trades',
    desc: 'Owners share the Native American art they hold and the stories behind it: pottery, weavings, jewelry and baskets, with maker and provenance details as the owners know them.',
    url: `${SITE_URL}/stories`,
    body: `<div class="wide"><div class="hero-index"><div class="eyebrow">Stories</div><h1>The pieces people keep, and why</h1><p class="dek">Owners share the Native American art they hold and what they know about it. <a href="/share-art">Share a piece</a> or <a href="/collections">browse whole collections</a>.</p></div>${cards ? `<div class="pgrid">${cards}</div>` : '<p class="dek" style="padding-bottom:48px">The first stories are coming soon. <a href="/share-art">Be the first to share a piece</a>.</p>'}<p class="pnote">Details are as stated by each owner. Heirloom does not certify authenticity.</p></div>`
  }));
});

app.get('/stories/:slug', (req, res) => {
  const s = db.prepare("SELECT * FROM art_stories WHERE slug=? AND status='approved'").get(req.params.slug);
  if (!s) return res.status(404).send(shopShell({ title: 'Story not found | Heirloom Trades', desc: 'This story was not found.', url: `${SITE_URL}/stories`, body: '<div class="wrap"><div class="ahead"><h1>Story not found</h1><p class="dek"><a href="/stories">Browse all stories</a></p></div></div>' }));
  let ph = []; try { ph = JSON.parse(s.photos || '[]'); } catch (e) {}
  const url = `${SITE_URL}/stories/${s.slug}`;
  const paras = s.story.split(/\n{2,}/).map(p => `<p>${escH(p).replace(/\n/g, '<br>')}</p>`).join('');
  const ld = JSON.stringify({ '@context': 'https://schema.org', '@type': 'Article', headline: s.title, author: { '@type': 'Person', name: s.display_name }, publisher: { '@type': 'Organization', name: 'Heirloom Trades' }, datePublished: s.approved_at || s.created_at, mainEntityOfPage: url, ...(ph[0] ? { image: SITE_URL + ph[0] } : {}) }).replace(/</g, '\\u003c');
  res.setHeader('Content-Type', 'text/html');
  res.send(shopShell({
    title: `${s.title} | Story | Heirloom Trades`,
    desc: s.story.slice(0, 155).replace(/\s+/g, ' ').trim(), url, ld, image: ph[0] ? SITE_URL + ph[0] : undefined,
    body: `<div class="wrap"><div class="ahead"><div class="eyebrow">${escH(s.category)} · shared by ${escH(s.display_name)}</div><h1>${escH(s.title)}</h1></div>
<article class="art">${ph.map((p, i) => `<figure style="margin:0 0 18px"><img src="${escH(p)}" alt="${escH(s.title)}${ph.length > 1 ? ' photo ' + (i + 1) : ''}" style="width:100%;height:auto;display:block"></figure>`).join('')}
${paras}${recordHtml(s)}
<p style="margin-top:32px"><a class="btn fill" href="/share-art">Share a piece of your own</a> &nbsp; <a href="/stories">More stories</a></p></article></div>`
  }));
});

app.get('/admin/stories', (req, res) => {
  if (req.query.key !== process.env.ADMIN_KEY) return res.status(401).send('Unauthorized');
  const rows = db.prepare("SELECT * FROM art_stories WHERE status='pending' ORDER BY created_at").all();
  const items = rows.map(s => {
    let ph = []; try { ph = JSON.parse(s.photos || '[]'); } catch (e) {}
    const rec = recordRows(s).map(([k, v]) => `<div><b>${escH(k)}:</b> ${escH(v)}</div>`).join('');
    return `<div style="border:1px solid #ccc;padding:14px;margin:14px 0;max-width:720px;font-family:system-ui,sans-serif">
<h3>${escH(s.title)} <small>(${escH(s.category)})</small></h3><div>${escH(s.owner_name)} · ${escH(s.owner_email)}${s.open_to_sell ? ' · <b>open to selling</b>' : ''}</div>
${s.review_notes ? `<div style="color:#b00">${escH(s.review_notes)}</div>` : ''}
<div style="margin:8px 0">${ph.map(p => `<img src="${escH(p)}" style="height:110px;margin-right:6px">`).join('')}</div>
<p style="white-space:pre-wrap">${escH(s.story)}</p>${rec}
<div style="margin-top:10px"><button onclick="act('${s.id}','approve')">Approve</button> <button onclick="act('${s.id}','reject')">Reject</button></div></div>`;
  }).join('');
  res.send(`<!doctype html><meta name="viewport" content="width=device-width,initial-scale=1"><title>Story review</title><body style="padding:12px"><h2>Stories to review (${rows.length})</h2>${items || '<p>Nothing waiting.</p>'}<script>async function act(id,a){const r=await fetch('/admin/stories/'+id+'/'+a,{method:'POST',headers:{'x-admin-key':new URLSearchParams(location.search).get('key')}});alert(r.ok?'Done':'Failed');if(r.ok)location.reload();}</script></body>`);
});
app.post('/admin/stories/:id/:action', (req, res) => {
  if ((req.headers['x-admin-key'] || req.query.key) !== process.env.ADMIN_KEY) return res.status(401).json({ error: 'Unauthorized' });
  const s = db.prepare('SELECT * FROM art_stories WHERE id=?').get(req.params.id);
  if (!s) return res.status(404).json({ error: 'Not found' });
  if (req.params.action === 'approve') {
    db.prepare("UPDATE art_stories SET status='approved', approved_at=datetime('now') WHERE id=?").run(s.id);
    sendEmail(s.owner_email, 'Your story is live | Heirloom Trades', emailTemplate('Your story is live', `<p style="font-size:15px;line-height:1.7;color:#1A1A14;">Thank you for sharing. Your story is now published:</p><p><a href="${SITE_URL}/stories/${s.slug}" style="color:#C8613F;">${SITE_URL}/stories/${s.slug}</a></p><p style="font-size:14px;color:#555;">Have more pieces? <a href="${SITE_URL}/my-collection" style="color:#C8613F;">Build your free collection</a>, private or shared.</p>${s.open_to_sell ? `<p style="font-size:14px;color:#555;">You said you may sell this piece someday. When you are ready, you can <a href="${SITE_URL}/sell-your-gear" style="color:#C8613F;">consign it with us</a>.</p>` : ''}`));
    return res.json({ ok: true });
  }
  if (req.params.action === 'reject') { db.prepare("UPDATE art_stories SET status='rejected' WHERE id=?").run(s.id); return res.json({ ok: true }); }
  res.status(400).json({ error: 'Unknown action' });
});

// ── MY COLLECTION (collectors, shareable collections, comments) ──────────────
db.exec(`CREATE TABLE IF NOT EXISTS collectors (email TEXT PRIMARY KEY, display_name TEXT, bio TEXT, created_at TEXT DEFAULT (datetime('now')));
CREATE TABLE IF NOT EXISTS collector_sessions (token TEXT PRIMARY KEY, email TEXT, kind TEXT, next_url TEXT, expires_at TEXT, used INTEGER DEFAULT 0, created_at TEXT DEFAULT (datetime('now')));
CREATE TABLE IF NOT EXISTS collections (id TEXT PRIMARY KEY, owner_email TEXT, name TEXT, slug TEXT, description TEXT, visibility TEXT DEFAULT 'private', created_at TEXT DEFAULT (datetime('now')));
CREATE TABLE IF NOT EXISTS collection_items (id TEXT PRIMARY KEY, collection_id TEXT, owner_email TEXT, slug TEXT, title TEXT, category TEXT, description TEXT, design TEXT, condition TEXT, maker_name TEXT, tribe_affiliation TEXT, year_made TEXT, materials TEXT, dimensions TEXT, provenance TEXT, record TEXT, photos TEXT, est_value TEXT, notes TEXT, hidden INTEGER DEFAULT 0, created_at TEXT DEFAULT (datetime('now')));
CREATE TABLE IF NOT EXISTS collection_comments (id TEXT PRIMARY KEY, target_type TEXT, target_id TEXT, collection_id TEXT, author_email TEXT, author_name TEXT, body TEXT, status TEXT DEFAULT 'visible', created_at TEXT DEFAULT (datetime('now')))`);
try { db.exec('ALTER TABLE collections ADD COLUMN feature_home INTEGER DEFAULT 1'); } catch (e) {}
try { db.exec('ALTER TABLE collection_items ADD COLUMN region TEXT'); } catch (e) {}
const collectorLoginLimiter = rateLimit({ windowMs: 60 * 60 * 1000, max: 8, standardHeaders: true, legacyHeaders: false, message: { error: 'Too many sign-in requests. Try again later.' } });
const commentLimiter = rateLimit({ windowMs: 60 * 60 * 1000, max: 20, standardHeaders: true, legacyHeaders: false, message: { error: 'You are commenting too fast. Try again later.' } });
const NATIVE_ART_KNOWLEDGE = require('./native-art-knowledge.js');
db.exec(`CREATE TABLE IF NOT EXISTS collector_ai_usage (email TEXT, ym TEXT, n INTEGER DEFAULT 0, PRIMARY KEY (email, ym));
CREATE TABLE IF NOT EXISTS collector_waitlist (email TEXT PRIMARY KEY, created_at TEXT DEFAULT (datetime('now')))`);
// Free tier: photo-based AI drafts per month. Set COLLECTOR_AI_FREE to change, COLLECTOR_AI_UNLIMITED (comma-separated emails) for exempt accounts.
const AI_FREE_PER_MONTH = parseInt(process.env.COLLECTOR_AI_FREE || '10', 10) || 10;
const aiUnlimited = (email) => String(process.env.COLLECTOR_AI_UNLIMITED || '').toLowerCase().split(',').map(x => x.trim()).filter(Boolean).includes(String(email).toLowerCase());
const aiYm = () => new Date().toISOString().slice(0, 7);
function aiQuota(email) {
  const row = db.prepare('SELECT n FROM collector_ai_usage WHERE email=? AND ym=?').get(email, aiYm());
  const used = row ? row.n : 0, unlimited = aiUnlimited(email);
  return { used, limit: AI_FREE_PER_MONTH, unlimited, left: unlimited ? 999 : Math.max(0, AI_FREE_PER_MONTH - used) };
}
const aiCount = (email) => db.prepare('INSERT INTO collector_ai_usage (email,ym,n) VALUES (?,?,1) ON CONFLICT(email,ym) DO UPDATE SET n=n+1').run(email, aiYm());
const aiLimitMsg = () => `You have used your ${AI_FREE_PER_MONTH} free AI drafts for this month. They reset on the 1st. Everything else, including cataloging, photos, tags and sharing, stays free and unlimited.`;
const cclip = (v, n) => String(v == null ? '' : v).trim().slice(0, n);
const safeNext = n => (typeof n === 'string' && /^\/[A-Za-z0-9\-_\/?=&.]*$/.test(n) && !n.startsWith('//')) ? n : '/my-collection';
function collectorAuth(req) {
  const m = /^Bearer (.+)$/.exec(req.headers.authorization || '');
  if (!m) return null;
  const s = db.prepare("SELECT email, expires_at FROM collector_sessions WHERE token=? AND kind='session'").get(m[1]);
  if (!s || new Date(s.expires_at) < new Date()) return null;
  return s.email;
}
function requireCollector(req, res, next) {
  const email = collectorAuth(req);
  if (!email) return res.status(401).json({ error: 'Please sign in.' });
  req.collector = email; next();
}
app.get('/my-collection', (req, res) => res.sendFile(path.join(__dirname, 'my-collection.html')));

app.post('/api/collector/login', collectorLoginLimiter, async (req, res) => {
  try {
    const email = cclip(req.body.email, 120).toLowerCase();
    if (!/^[^@\s]+@[^@\s]+\.[^@\s]+$/.test(email)) return res.status(400).json({ error: 'Please enter a valid email.' });
    const token = uuidv4() + uuidv4();
    db.prepare("INSERT INTO collector_sessions (token,email,kind,next_url,expires_at) VALUES (?,?,'link',?,?)").run(token, email, safeNext(req.body.next), new Date(Date.now() + 30 * 60 * 1000).toISOString());
    const link = `${BASE_URL}/my-collection?t=${token}`;
    const sentOk = await sendEmail(email, 'Your Heirloom sign-in link', emailTemplate('Sign in to your collection', `<p style="font-size:15px;color:#1A1A14;line-height:1.7;margin:0 0 20px;">Click below to open your collection. The link works once and expires in 30 minutes.</p><a href="${link}" style="display:inline-block;background:#C8613F;color:white;padding:14px 28px;font-size:14px;font-weight:600;text-decoration:none;">Open my collection</a><p style="font-size:12px;color:#888;margin:20px 0 0;">If you did not request this, ignore this email.</p>`));
    if (!sentOk) return res.status(502).json({ error: 'We could not send the email right now. Please try again shortly.' });
    res.json({ success: true });
  } catch (err) { res.status(500).json({ error: 'Could not send the link. Please try again.' }); }
});
app.post('/api/collector/verify', (req, res) => {
  const t = cclip(req.body.token, 200);
  const s = db.prepare("SELECT * FROM collector_sessions WHERE token=? AND kind='link'").get(t);
  if (!s || s.used || new Date(s.expires_at) < new Date()) return res.status(401).json({ error: 'This link has expired or was already used. Request a new one.' });
  db.prepare('UPDATE collector_sessions SET used=1 WHERE token=?').run(t);
  const session = uuidv4() + uuidv4();
  db.prepare("INSERT INTO collector_sessions (token,email,kind,expires_at,used) VALUES (?,?,'session',?,1)").run(session, s.email, new Date(Date.now() + 60 * 24 * 60 * 60 * 1000).toISOString());
  db.prepare('INSERT OR IGNORE INTO collectors (email) VALUES (?)').run(s.email);
  const hasCol = db.prepare('SELECT 1 FROM collections WHERE owner_email=?').get(s.email);
  if (!hasCol) { const id = uuidv4(); db.prepare("INSERT INTO collections (id,owner_email,name,slug,visibility) VALUES (?,?,?,?,'private')").run(id, s.email, 'My Collection', 'my-collection-' + id.slice(0, 6)); }
  res.json({ success: true, session, next: safeNext(s.next_url) });
});
app.get('/api/collector/me', requireCollector, (req, res) => {
  const me = db.prepare('SELECT email, display_name, bio FROM collectors WHERE email=?').get(req.collector) || { email: req.collector };
  const collections = db.prepare('SELECT * FROM collections WHERE owner_email=? ORDER BY created_at').all(req.collector);
  const items = db.prepare('SELECT * FROM collection_items WHERE owner_email=? ORDER BY created_at DESC').all(req.collector);
  res.json({ me, collections, items: items.map(i => ({ ...i, photos: JSON.parse(i.photos || '[]'), record: JSON.parse(i.record || '{}') })), ai: aiQuota(req.collector), site: SITE_URL });
});
app.put('/api/collector/profile', requireCollector, (req, res) => {
  db.prepare('INSERT INTO collectors (email,display_name,bio) VALUES (?,?,?) ON CONFLICT(email) DO UPDATE SET display_name=excluded.display_name, bio=excluded.bio')
    .run(req.collector, cclip(req.body.display_name, 60), cclip(req.body.bio, 400));
  res.json({ success: true });
});
app.post('/api/collector/collections', requireCollector, (req, res) => {
  const name = cclip(req.body.name, 80);
  if (!name) return res.status(400).json({ error: 'Please name the collection.' });
  if (db.prepare('SELECT COUNT(*) c FROM collections WHERE owner_email=?').get(req.collector).c >= 10) return res.status(400).json({ error: 'Collection limit reached.' });
  const id = uuidv4();
  db.prepare("INSERT INTO collections (id,owner_email,name,slug,description,visibility) VALUES (?,?,?,?,?,'private')").run(id, req.collector, name, `${slugify(name) || 'collection'}-${id.slice(0, 6)}`, cclip(req.body.description, 600));
  res.json({ success: true, id });
});
app.put('/api/collector/collections/:id', requireCollector, (req, res) => {
  const c = db.prepare('SELECT * FROM collections WHERE id=? AND owner_email=?').get(req.params.id, req.collector);
  if (!c) return res.status(404).json({ error: 'Not found' });
  const vis = req.body.visibility === 'public' ? 'public' : (req.body.visibility === 'private' ? 'private' : c.visibility);
  if (vis === 'public') {
    const me = db.prepare('SELECT display_name FROM collectors WHERE email=?').get(req.collector);
    if (!me || !me.display_name) return res.status(400).json({ error: 'Add a name to show (your profile) before sharing a collection.' });
    for (const i of db.prepare('SELECT title,description,provenance,materials,record FROM collection_items WHERE collection_id=? AND hidden=0').all(c.id)) {
      const r = (() => { try { return JSON.parse(i.record || '{}'); } catch (e) { return {}; } })();
      const why = screenProhibited(i.title, i.description, i.provenance, i.materials, r.method, r.repair_note);
      if (why) return res.status(400).json({ error: `"${i.title}" cannot be shared publicly. ${why} You can hide that piece or keep the collection private.` });
    }
  }
  db.prepare('UPDATE collections SET name=?, description=?, visibility=? WHERE id=?').run(cclip(req.body.name, 80) || c.name, req.body.description != null ? cclip(req.body.description, 600) : c.description, vis, c.id);
  if (req.body.feature_home != null) db.prepare('UPDATE collections SET feature_home=? WHERE id=?').run(req.body.feature_home ? 1 : 0, c.id);
  res.json({ success: true, visibility: vis, url: `${SITE_URL}/c/${c.slug}` });
});
app.delete('/api/collector/collections/:id', requireCollector, (req, res) => {
  const c = db.prepare('SELECT id FROM collections WHERE id=? AND owner_email=?').get(req.params.id, req.collector);
  if (!c) return res.status(404).json({ error: 'Not found' });
  if (db.prepare('SELECT COUNT(*) c FROM collections WHERE owner_email=?').get(req.collector).c <= 1) return res.status(400).json({ error: 'You need at least one collection.' });
  db.prepare('DELETE FROM collection_comments WHERE collection_id=?').run(c.id);
  db.prepare('DELETE FROM collection_items WHERE collection_id=?').run(c.id);
  db.prepare('DELETE FROM collections WHERE id=?').run(c.id);
  res.json({ success: true });
});
function itemFieldsFromBody(b) {
  return {
    title: cclip(b.title, 140), category: cclip(b.category, 60) || 'Other', description: cclip(b.description, 3000), design: cclip(b.design, 300),
    condition: cclip(b.condition, 30), maker_name: cclip(b.maker_name, 120), tribe_affiliation: cclip(b.tribe_affiliation, 120), region: cclip(b.region, 120), year_made: cclip(b.year_made, 40),
    materials: cclip(b.materials, 300), dimensions: cclip(b.dimensions, 120), provenance: cclip(b.provenance, 1500), est_value: cclip(b.est_value, 60), notes: cclip(b.notes, 2000),
    hidden: ['1', 'true', 'on'].includes(String(b.hidden)) ? 1 : 0, record: JSON.stringify(buildRecord(b))
  };
}
const uploadMsg = (err) => err.code === 'LIMIT_FILE_SIZE' ? 'One of the photos is over 10 MB. Try a smaller photo.' : err.code === 'LIMIT_UNEXPECTED_FILE' ? 'You can add up to 6 photos at a time.' : (err.message === 'Images only' ? 'Only photo files can be added (JPG, PNG, WebP).' : (err.message || 'The photos could not be uploaded.'));
const itemUpload = (req, res, next) => upload.array('photos', 6)(req, res, err => err ? res.status(400).json({ error: uploadMsg(err) }) : next());
app.post('/api/collector/items', requireCollector, itemUpload, (req, res) => {
  const fail = (m) => { (req.files || []).forEach(f => fs.unlink(f.path, () => {})); return res.status(400).json({ error: m }); };
  const col = db.prepare('SELECT * FROM collections WHERE id=? AND owner_email=?').get(req.body.collection_id, req.collector);
  if (!col) return fail('Collection not found.');
  const f = itemFieldsFromBody(req.body);
  if (!f.title) return fail('Please give the piece a title.');
  const photos = (req.files || []).map(x => '/uploads/' + x.filename);
  if (!photos.length) return fail('Please add at least one photo.');
  if (db.prepare('SELECT COUNT(*) c FROM collection_items WHERE owner_email=?').get(req.collector).c >= 300) return fail('Item limit reached.');
  if (col.visibility === 'public' && !f.hidden) { const why = screenProhibited(f.title, f.description, f.provenance, f.materials); if (why) return fail(why + ' Hide it or make the collection private.'); }
  const id = uuidv4();
  db.prepare(`INSERT INTO collection_items (id,collection_id,owner_email,slug,title,category,description,design,condition,maker_name,tribe_affiliation,region,year_made,materials,dimensions,provenance,record,photos,est_value,notes,hidden) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)`)
    .run(id, col.id, req.collector, `${slugify(f.title) || 'piece'}-${id.slice(0, 5)}`, f.title, f.category, f.description, f.design, f.condition, f.maker_name, f.tribe_affiliation, f.region, f.year_made, f.materials, f.dimensions, f.provenance, f.record, JSON.stringify(photos), f.est_value, f.notes, f.hidden);
  res.json({ success: true, id });
});
app.put('/api/collector/items/:id', requireCollector, itemUpload, (req, res) => {
  const fail = (m) => { (req.files || []).forEach(f => fs.unlink(f.path, () => {})); return res.status(400).json({ error: m }); };
  const it = db.prepare('SELECT * FROM collection_items WHERE id=? AND owner_email=?').get(req.params.id, req.collector);
  if (!it) return fail('Not found.');
  const f = itemFieldsFromBody(req.body);
  if (!f.title) return fail('Please give the piece a title.');
  let photos = []; try { photos = JSON.parse(it.photos || '[]'); } catch (e) {}
  let remove = []; try { remove = JSON.parse(req.body.remove_photos || '[]'); } catch (e) {}
  const removed = photos.filter(p => remove.includes(p));
  photos = photos.filter(p => !remove.includes(p)).concat((req.files || []).map(x => '/uploads/' + x.filename)).slice(0, 8);
  if (!photos.length) return fail('A piece needs at least one photo.');
  const col = db.prepare('SELECT visibility FROM collections WHERE id=?').get(it.collection_id);
  if (col && col.visibility === 'public' && !f.hidden) { const why = screenProhibited(f.title, f.description, f.provenance, f.materials); if (why) return fail(why + ' Hide it or make the collection private.'); }
  db.prepare('UPDATE collection_items SET title=?,category=?,description=?,design=?,condition=?,maker_name=?,tribe_affiliation=?,region=?,year_made=?,materials=?,dimensions=?,provenance=?,record=?,photos=?,est_value=?,notes=?,hidden=? WHERE id=?')
    .run(f.title, f.category, f.description, f.design, f.condition, f.maker_name, f.tribe_affiliation, f.region, f.year_made, f.materials, f.dimensions, f.provenance, f.record, JSON.stringify(photos), f.est_value, f.notes, f.hidden, it.id);
  removed.forEach(p => fs.unlink(path.join(uploadDir, path.basename(p)), () => {}));
  res.json({ success: true });
});
app.delete('/api/collector/items/:id', requireCollector, (req, res) => {
  const it = db.prepare('SELECT * FROM collection_items WHERE id=? AND owner_email=?').get(req.params.id, req.collector);
  if (!it) return res.status(404).json({ error: 'Not found' });
  try { JSON.parse(it.photos || '[]').forEach(p => fs.unlink(path.join(uploadDir, path.basename(p)), () => {})); } catch (e) {}
  db.prepare("DELETE FROM collection_comments WHERE target_type='item' AND target_id=?").run(it.id);
  db.prepare('DELETE FROM collection_items WHERE id=?').run(it.id);
  res.json({ success: true });
});

// AI draft of a description from photos + the owner's own notes. Never asserts authenticity.
const describeCounts = new Map();
app.post('/api/collector/describe', requireCollector, async (req, res) => {
  try {
    if (!process.env.ANTHROPIC_API_KEY) return res.status(503).json({ error: 'AI drafting is not available right now.' });
    if (aiQuota(req.collector).left <= 0) return res.status(402).json({ error: aiLimitMsg(), upgrade: true });
    const day = new Date().toISOString().slice(0, 10) + req.collector;
    const n = (describeCounts.get(day) || 0) + 1;
    if (n > 25) return res.status(429).json({ error: 'Daily drafting limit reached. Try again tomorrow.' });
    describeCounts.set(day, n);
    const b = req.body || {};
    const urls = (Array.isArray(b.photos) ? b.photos : []).filter(p => typeof p === 'string' && /^\/uploads\/[\w\-.]+$/.test(p)).slice(0, 4);
    const images = [];
    for (const u of urls) {
      try {
        const fp = path.join(uploadDir, path.basename(u));
        const st = fs.statSync(fp); if (st.size > 4.5 * 1024 * 1024) continue;
        const ext = path.extname(fp).toLowerCase();
        const mt = { '.jpg': 'image/jpeg', '.jpeg': 'image/jpeg', '.png': 'image/png', '.webp': 'image/webp', '.gif': 'image/gif' }[ext];
        if (!mt) continue;
        images.push({ type: 'image', source: { type: 'base64', media_type: mt, data: fs.readFileSync(fp).toString('base64') } });
      } catch (e) {}
    }
    const facts = [['Region (owner-stated)', b.region], ['Everything the owner says they know (owner-stated)', cclip(b.know || '', 1500)], ['Title', b.title], ['Category', b.category], ['Maker (owner-stated)', b.maker_name], ['Tribe or pueblo (owner-stated)', b.tribe_affiliation], ['Year (owner-stated)', b.year_made], ['Materials (owner-stated)', b.materials], ['Dimensions', b.dimensions], ['Condition', b.condition], ['Provenance (owner-stated)', b.provenance]].filter(([, v]) => v).map(([k, v]) => `${k}: ${cclip(v, 400)}`).join('\n');
    const prompt = `You are drafting a catalog entry for a private collector's record of a Native American art piece.

${facts || 'No details provided.'}

${NATIVE_ART_KNOWLEDGE}

Write JSON only, with these keys:
"title": a specific, catalog-style title of 6 to 12 words naming the object type, the style it appears consistent with, dominant colors and main motif, plus the owner's size if given. Never use a maker or tribe name or generic wording like "woven textile" when a specific type is clear.
"description": 3 to 5 plain sentences: object type and scale (owner's size if given), colors, motifs and layout, visible construction details (weave, edge finish, tassels, stone setting, stamp work, firing marks) and visible condition. Use specific Southwest vocabulary where the photos support it and word style as "appears consistent with". Attribute maker, tribe, age and origin to the owner ("the owner states") and never present them as established. End with one sentence naming the regional or stylistic tradition the visible features resemble (for example Chinle, Wide Ruins, Ganado, Two Grey Hills, Yei, Storm Pattern, Hopi overlay, Zuni needlepoint), worded "the [features] resemble the [X] style", and state that style resemblance does not establish who made it or where. If no tradition is clear, omit this sentence.
"design": one short phrase on the visible design, color and form (for example "Black-on-white fine-line geometric bands").
"type": one short phrase on the type or style the piece appears to resemble, worded as "appears consistent with" and not as a firm identification.
"questions": up to 3 short things the owner could check to document it better (signature on the base, construction, materials).

Rules: Do not say a piece is authentic, genuine, handmade by a named artist, or valuable. Do not give prices. Do not invent a maker, tribe, date or provenance. If photos are unclear, say what cannot be determined. No hype words. Return valid JSON and nothing else.`;
    const r = await fetch('https://api.anthropic.com/v1/messages', {
      method: 'POST', headers: { 'x-api-key': process.env.ANTHROPIC_API_KEY, 'anthropic-version': '2023-06-01', 'Content-Type': 'application/json' },
      body: JSON.stringify({ model: 'claude-sonnet-5-5', max_tokens: 700, messages: [{ role: 'user', content: [...images, { type: 'text', text: prompt }] }] })
    });
    const data = await r.json();
    if (!r.ok) console.error('describe API error', r.status, JSON.stringify(data).slice(0, 300));
    const txt = (data.content || []).filter(x => x.type === 'text').map(x => x.text).join('') || '';
    const m = txt.match(/\{[\s\S]*\}/);
    if (!m) return res.status(502).json({ error: 'Could not draft a description. Please try again.' });
    const j = JSON.parse(m[0]);
    aiCount(req.collector);
    res.json({ success: true, title: cclip(j.title, 140), description: cclip(j.description, 1200), design: cclip(j.design, 200), type: cclip(j.type, 200), questions: Array.isArray(j.questions) ? j.questions.slice(0, 3).map(q => cclip(q, 160)) : [], used_photos: images.length });
  } catch (err) { console.error('describe error', err.message); res.status(502).json({ error: 'Could not draft a description. Please try again.' }); }
});

app.post('/api/collector/waitlist', requireCollector, (req, res) => {
  db.prepare('INSERT OR IGNORE INTO collector_waitlist (email) VALUES (?)').run(req.collector);
  res.json({ success: true });
});
// Rewrites the owner's own description into gallery structure. Adds no new facts.
app.post('/api/collector/polish', requireCollector, async (req, res) => {
  try {
    if (!process.env.ANTHROPIC_API_KEY) return res.status(503).json({ error: 'AI is not available right now.' });
    const day = 'polish' + new Date().toISOString().slice(0, 10) + req.collector;
    const n = (describeCounts.get(day) || 0) + 1;
    if (n > 40) return res.status(429).json({ error: 'Daily limit reached. Try again tomorrow.' });
    describeCounts.set(day, n);
    const b = req.body || {};
    const draft = cclip(b.description, 3000);
    if (draft.length < 15) return res.status(400).json({ error: 'Write or draft a description first, then tighten it.' });
    const facts = [['Title', b.title], ['Category', b.category], ['Size (owner-stated)', b.dimensions], ['Condition', b.condition], ['Materials (owner-stated)', b.materials], ['Maker (owner-stated)', b.maker_name], ['Tribe or pueblo (owner-stated)', b.tribe_affiliation], ['Year (owner-stated)', b.year_made], ['Provenance (owner-stated)', b.provenance], ['Repairs', b.repair_note]].filter(([, v]) => v).map(([k, v]) => `${k}: ${cclip(v, 400)}`).join('\n');
    const prompt = `You are editing a catalog description of a Native American art piece so it reads like a careful gallery or auction-house entry.

${NATIVE_ART_KNOWLEDGE}

Owner details:
${facts || 'none'}

Owner's current description:
"""${draft}"""

Rewrite the description in this order, in plain sentences, 90 to 170 words, no headings, no bullet points:
1. One opening sentence: object type, style it appears consistent with, size if the owner gave it.
2. Visual description: colors, layout, motifs, surface or weave, edges, marks.
3. Materials and construction, only as stated by the owner or clearly visible in the text.
4. Condition, stated plainly with where any wear or repair is.
5. Provenance in the owner's words, attributed "the owner states".
6. A final short sentence that maker, age and origin are owner-stated and not independently verified (only if any are mentioned).

Hard rules: add NO new facts. Use only what is in the owner's description and details above. Do not invent a maker, tribe, date, size, material or provenance. Never say authentic, genuine, rare, museum quality, valuable or investment. Keep every flaw the owner mentioned. Do not use hype words.

Return exactly this plain-text format and nothing else:
DESCRIPTION:
<the rewritten description as one paragraph>
MISSING:
- <up to 4 short lines naming useful facts the owner has not given, such as size, signature or mark, repairs, provenance, condition detail>`;
    const r = await fetch('https://api.anthropic.com/v1/messages', {
      method: 'POST', headers: { 'x-api-key': process.env.ANTHROPIC_API_KEY, 'anthropic-version': '2023-06-01', 'Content-Type': 'application/json' },
      body: JSON.stringify({ model: 'claude-sonnet-5-5', max_tokens: 1200, messages: [{ role: 'user', content: prompt }] })
    });
    const data = await r.json();
    if (!r.ok) { console.error('polish API error', r.status, JSON.stringify(data).slice(0, 300)); return res.status(502).json({ error: 'Could not tighten the description. Please try again.' }); }
    const txt = (data.content || []).filter(x => x.type === 'text').map(x => x.text).join('');
    const dm = txt.match(/DESCRIPTION:\s*([\s\S]*?)(?:\n\s*MISSING:|$)/i);
    const out = cclip(dm ? dm[1].replace(/\s*\n\s*/g, ' ') : '', 3000);
    if (!out) { console.error('polish parse failed:', txt.slice(0, 300)); return res.status(502).json({ error: 'Could not tighten the description. Please try again.' }); }
    const mm = txt.match(/MISSING:\s*([\s\S]*)$/i);
    const missing = mm ? mm[1].split('\n').map(x => x.replace(/^[\s\-*\u2022]+/, '').trim()).filter(Boolean).slice(0, 4).map(x => cclip(x, 80)) : [];
    const why = screenProhibited(out);
    res.json({ success: true, description: out, missing, flagged: why || '' });
  } catch (err) { console.error('polish error', err.message); res.status(502).json({ error: 'Could not tighten the description. Please try again.' }); }
});

const analyzeUpload = (req, res, next) => upload.array('photos', 4)(req, res, err => err ? res.status(400).json({ error: err.message }) : next());
const COL_CATS = ['Acoma Pottery','Hopi Pottery','Santa Clara Pottery','San Ildefonso Pottery','Zuni Pottery','Micaceous Pottery','Storytellers','Other Pueblo Pottery','Navajo Pottery','Bracelets & Cuffs','Rings','Necklaces','Earrings','Zuni Inlay & Needlepoint','Heishi & Beadwork Jewelry','Concho Belts & Buckles','Navajo Rugs','Navajo Weavings','Blankets & Textiles','Baskets','Katsina Carvings','Fetishes & Carvings','Paintings','Prints & Drawings','Beadwork','Other'];
app.post('/api/collector/analyze', requireCollector, analyzeUpload, async (req, res) => {
  const files = req.files || [];
  const cleanup = () => files.forEach(f => fs.unlink(f.path, () => {}));
  try {
    if (!process.env.ANTHROPIC_API_KEY) { cleanup(); return res.status(503).json({ error: 'AI help is not available right now.' }); }
    if (aiQuota(req.collector).left <= 0) { cleanup(); return res.status(402).json({ error: aiLimitMsg(), upgrade: true }); }
    const day = new Date().toISOString().slice(0, 10) + req.collector;
    const n = (describeCounts.get(day) || 0) + 1;
    if (n > 25) { cleanup(); return res.status(429).json({ error: 'Daily AI limit reached. Try again tomorrow.' }); }
    describeCounts.set(day, n);
    const images = [];
    for (const f of files) {
      try {
        if (f.size > 4.5 * 1024 * 1024) continue;
        const mt = { '.jpg': 'image/jpeg', '.jpeg': 'image/jpeg', '.png': 'image/png', '.webp': 'image/webp', '.gif': 'image/gif' }[path.extname(f.path).toLowerCase()];
        if (!mt) continue;
        images.push({ type: 'image', source: { type: 'base64', media_type: mt, data: fs.readFileSync(f.path).toString('base64') } });
      } catch (e) {}
    }
    cleanup();
    if (!images.length) return res.status(400).json({ error: 'Add at least one photo first.' });
    const ownerSize = cclip((req.body && req.body.dimensions) || '', 120);
    const ownerCat = cclip((req.body && req.body.category) || '', 60);
    const ownerKnow = cclip((req.body && req.body.know) || '', 1500);
    const ownerBits = [['Artist or maker', req.body && req.body.maker_name], ['Tribe or pueblo', req.body && req.body.tribe_affiliation], ['Region', req.body && req.body.region], ['Condition', req.body && req.body.condition]].filter(x => x[1]).map(x => x[0] + ': ' + cclip(x[1], 120)).join('; ');
    const prompt = `You are helping a private collector record a Native American art piece from photos.

Owner-stated size: ${ownerSize || 'not given'}. Owner-selected category: ${ownerCat || 'not given'}.
Everything the owner says they know (treat as owner-stated, attribute with "the owner states", never as established fact): ${ownerKnow || 'nothing given'}. Other owner-stated details: ${ownerBits || 'none'}. Use the owner's size for the value estimate. If the piece is a weaving, rug or textile and no size is given, leave estimated_value empty.

${NATIVE_ART_KNOWLEDGE}

Write JSON only, with these keys:
"title": a specific, catalog-style title of 6 to 12 words that names the object type, the style it appears consistent with, the dominant colors, and the main motif, plus the owner's size if given. Example: "Small pictorial weaving, Yei-style figures and corn, green on cream, 12 x 8 in". Never use a maker or tribe name. Never use generic wording like "woven textile" or "piece" when a specific type (rug, sampler, mat, wall hanging, jar, bowl, cuff, buckle) is clear.
"category": exactly one of: ${COL_CATS.join(' | ')}. Use "Other" if unsure.
"materials": what the piece appears to be made of, hedged ("appears to be silver with turquoise"). Empty string if unclear.
"design": one short phrase on the visible design, color and form.
"marks": text or symbols you can see stamped, signed or written on the piece, transcribed literally and described as "appears to read". Empty string if none visible. Never identify who the mark belongs to.
"condition_note": one short sentence on visible wear, chips, cracks or repairs. Empty string if not visible.
"description": 3 to 5 plain sentences a collector would find useful: object type and approximate scale (owner's size if given), colors, motifs and layout, construction details you can see (weave or tight even weave, edge finish, tassels or fringe, stone setting, bezel, stamp work, firing marks), and visible condition. Use specific Southwest vocabulary where the photos support it (for example Yei-style, pictorial, banded, storm pattern, eye dazzler, overlay, repousse, bezel-set, sunburst stamp work, polychrome, black-on-white) and word style as "appears consistent with". Do not state a maker, tribe, age or origin. End with one sentence naming the regional or stylistic tradition the visible features resemble (for example Chinle, Wide Ruins, Ganado, Two Grey Hills, Yei, Storm Pattern, Hopi overlay, Zuni needlepoint), worded "the [features] resemble the [X] style", and state that style resemblance does not establish who made it or where. If no tradition is clear, omit this sentence.
"estimated_value": a deliberately wide, rough US dollar range for private record-keeping only, based on what is visible (type, size, materials, condition), for example "$150 to $400". Use an empty string if the photos do not support any estimate. This is not an appraisal and must not assume a named maker.
"questions": up to 3 short things the owner could check or photograph to document it better.

Rules: Never say a piece is authentic, genuine, handmade by a named artist, or valuable. Give a price only in estimated_value and nowhere else. Do not guess a maker, tribe, date or provenance. If photos are unclear, say what cannot be determined. No hype words. Return valid JSON and nothing else.`;
    const r = await fetch('https://api.anthropic.com/v1/messages', {
      method: 'POST', headers: { 'x-api-key': process.env.ANTHROPIC_API_KEY, 'anthropic-version': '2023-06-01', 'Content-Type': 'application/json' },
      body: JSON.stringify({ model: 'claude-sonnet-5-5', max_tokens: 900, messages: [{ role: 'user', content: [...images, { type: 'text', text: prompt }] }] })
    });
    const data = await r.json();
    if (!r.ok) console.error('analyze API error', r.status, JSON.stringify(data).slice(0, 300));
    const txt = (data.content || []).filter(x => x.type === 'text').map(x => x.text).join('') || '';
    const m = txt.match(/\{[\s\S]*\}/);
    if (!m) return res.status(502).json({ error: 'Could not read the photos. Please try again.' });
    const j = JSON.parse(m[0]);
    const prohibited = screenProhibited(j.title, j.description, j.materials);
    if (prohibited) return res.status(422).json({ error: 'This piece cannot be recorded here. ' + prohibited });
    aiCount(req.collector);
    res.json({ success: true, title: cclip(j.title, 140), category: COL_CATS.includes(j.category) ? j.category : '', materials: cclip(j.materials, 300), design: cclip(j.design, 200), marks: cclip(j.marks, 200), condition_note: cclip(j.condition_note, 200), description: cclip(j.description, 1000), estimated_value: cclip(j.estimated_value, 60), questions: Array.isArray(j.questions) ? j.questions.slice(0, 3).map(q => cclip(q, 160)) : [], used_photos: images.length });
  } catch (err) { cleanup(); console.error('analyze error', err.message); res.status(502).json({ error: 'Could not read the photos. Please try again.' }); }
});

// Public pages
function colOwnerName(email) { const c = db.prepare('SELECT display_name FROM collectors WHERE email=?').get(email); return (c && c.display_name) || 'A collector'; }
const COMMENT_CSS = `<style>.cm{max-width:46em;margin:40px 0}.cm h2{font-family:var(--disp);font-weight:400;font-size:28px;margin-bottom:14px}.cm-i{border-top:1px solid var(--line);padding:14px 0;font-family:system-ui,sans-serif;font-size:15px;line-height:1.6}.cm-i b{color:var(--sand)}.cm-i small{color:var(--mut);margin-left:8px}.cm-i button{background:none;border:0;color:var(--mut);cursor:pointer;margin-left:10px;font-size:12px}.cm textarea{width:100%;min-height:90px;background:var(--bg2);border:1px solid var(--line);color:var(--tx);font:inherit;font-size:16px;padding:12px;border-radius:0}.cm .btn{cursor:pointer;margin-top:10px}#cm-msg{font-size:14px;margin-top:8px}</style>`;
function commentsBlock(type, id) {
  return `${COMMENT_CSS}<section class="cm" id="cm" data-t="${type}" data-i="${escH(id)}"><h2>Talk about this piece</h2><div id="cm-list"></div><div id="cm-form"></div><p style="font-size:12px;color:#8f8878;margin-top:14px">Be kind and stick to the art. No links or ads. Owners and Heirloom can remove comments. Opinions are the commenters' own.</p></section>
<script>(function(){var el=document.getElementById('cm'),T=el.dataset.t,I=el.dataset.i,tok=null;try{tok=localStorage.getItem('hl_collector')}catch(e){}
function esc(s){return String(s).replace(/[&<>"]/g,function(c){return{'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;'}[c]})}
function h(){return tok?{Authorization:'Bearer '+tok}:{}}
async function load(){var r=await fetch('/api/comments?type='+T+'&id='+encodeURIComponent(I),{headers:h()});var j=await r.json();
document.getElementById('cm-list').innerHTML=(j.comments||[]).map(function(c){return '<div class="cm-i"><b>'+esc(c.author_name)+'</b><small>'+esc(c.created_at.slice(0,10))+'</small>'+(c.can_delete?'<button data-d="'+c.id+'">Delete</button>':'')+(tok?'<button data-r="'+c.id+'">Report</button>':'')+'<div>'+esc(c.body).replace(/\\n/g,'<br>')+'</div></div>'}).join('')||'<p style="color:#8f8878">No comments yet. Start the conversation.</p>';
var f=document.getElementById('cm-form');
if(!tok){f.innerHTML='<p><a href="/my-collection?next='+encodeURIComponent(location.pathname)+'">Sign in with your email</a> to comment. No password needed.</p>';}
else if(!j.me_named){f.innerHTML='<p>Add a name to show on your <a href="/my-collection">profile</a> before commenting.</p>';}
else{f.innerHTML='<textarea id="cm-b" maxlength="1000" placeholder="Share what you notice, ask about the maker, or tell a story of your own."></textarea><button class="btn fill" id="cm-s">Post comment</button><div id="cm-msg"></div>';
document.getElementById('cm-s').onclick=async function(){var m=document.getElementById('cm-msg');m.textContent='Posting...';var r=await fetch('/api/comments',{method:'POST',headers:Object.assign({'Content-Type':'application/json'},h()),body:JSON.stringify({target_type:T,target_id:I,body:document.getElementById('cm-b').value})});var j2=await r.json();if(r.ok){load()}else{m.textContent=j2.error||'Could not post.'}};}
document.querySelectorAll('[data-d]').forEach(function(b){b.onclick=async function(){if(!confirm('Delete this comment?'))return;await fetch('/api/comments/'+b.dataset.d,{method:'DELETE',headers:h()});load()}});
document.querySelectorAll('[data-r]').forEach(function(b){b.onclick=async function(){await fetch('/api/comments/'+b.dataset.r+'/report',{method:'POST',headers:h()});b.textContent='Reported';b.disabled=true}});}
load();})();</script>`;
}
app.get('/api/comments', (req, res) => {
  const type = req.query.type === 'collection' ? 'collection' : 'item';
  const id = cclip(req.query.id, 80);
  const col = type === 'collection' ? db.prepare("SELECT id, owner_email FROM collections WHERE id=? AND visibility='public'").get(id)
    : db.prepare("SELECT c.id, c.owner_email FROM collection_items i JOIN collections c ON c.id=i.collection_id WHERE i.id=? AND i.hidden=0 AND c.visibility='public'").get(id);
  if (!col) return res.json({ comments: [] });
  const me = collectorAuth(req);
  const named = me ? !!(db.prepare('SELECT display_name FROM collectors WHERE email=?').get(me) || {}).display_name : false;
  const rows = db.prepare("SELECT id, author_email, author_name, body, created_at FROM collection_comments WHERE target_type=? AND target_id=? AND status='visible' ORDER BY created_at LIMIT 300").all(type, id);
  res.json({ me_named: named, comments: rows.map(r => ({ id: r.id, author_name: r.author_name, body: r.body, created_at: r.created_at, can_delete: !!me && (me === r.author_email || me === col.owner_email) })) });
});
app.post('/api/comments', commentLimiter, requireCollector, (req, res) => {
  const type = req.body.target_type === 'collection' ? 'collection' : 'item';
  const id = cclip(req.body.target_id, 80);
  const body = cclip(req.body.body, 1000);
  const me = db.prepare('SELECT display_name FROM collectors WHERE email=?').get(req.collector);
  if (!me || !me.display_name) return res.status(400).json({ error: 'Add a name to show on your profile first.' });
  if (body.length < 2) return res.status(400).json({ error: 'Write a comment first.' });
  if (/https?:\/\/|www\.|\b[a-z0-9-]+\.(com|net|org|io|co|shop|biz|xyz)\b/i.test(body)) return res.status(400).json({ error: 'Please leave links out of comments.' });
  const col = type === 'collection' ? db.prepare("SELECT id, owner_email, name FROM collections WHERE id=? AND visibility='public'").get(id)
    : db.prepare("SELECT c.id, c.owner_email, i.title name FROM collection_items i JOIN collections c ON c.id=i.collection_id WHERE i.id=? AND i.hidden=0 AND c.visibility='public'").get(id);
  if (!col) return res.status(404).json({ error: 'That page is not available for comments.' });
  db.prepare('INSERT INTO collection_comments (id,target_type,target_id,collection_id,author_email,author_name,body) VALUES (?,?,?,?,?,?,?)').run(uuidv4(), type, id, col.id, req.collector, me.display_name, body);
  if (col.owner_email !== req.collector) sendEmail(col.owner_email, `New comment on ${col.name}`, emailTemplate('New comment', `<p style="font-size:15px;line-height:1.7;color:#1A1A14;"><b>${escH(me.display_name)}</b> commented on <b>${escH(col.name)}</b>:</p><p style="font-size:15px;line-height:1.7;color:#333;">${escH(body)}</p><p><a href="${SITE_URL}/my-collection" style="color:#C8613F;">Open your collection</a></p>`));
  res.json({ success: true });
});
app.delete('/api/comments/:id', requireCollector, (req, res) => {
  const c = db.prepare('SELECT cc.*, col.owner_email owner FROM collection_comments cc LEFT JOIN collections col ON col.id=cc.collection_id WHERE cc.id=?').get(req.params.id);
  if (!c || (c.author_email !== req.collector && c.owner !== req.collector)) return res.status(404).json({ error: 'Not found' });
  db.prepare("UPDATE collection_comments SET status='deleted' WHERE id=?").run(c.id);
  res.json({ success: true });
});
app.post('/api/comments/:id/report', commentLimiter, requireCollector, (req, res) => {
  const c = db.prepare('SELECT * FROM collection_comments WHERE id=?').get(req.params.id);
  if (c) sendEmail(NOTIFY_EMAIL, '[Heirloom] Comment reported', `Comment ${c.id} by ${c.author_name} (${c.author_email}):\n\n${c.body}\n\nRemove: POST ${BASE_URL}/admin/comments/${c.id}/delete with x-admin-key.`);
  res.json({ success: true });
});
app.post('/admin/comments/:id/delete', (req, res) => {
  if ((req.headers['x-admin-key'] || req.query.key) !== process.env.ADMIN_KEY) return res.status(401).json({ error: 'Unauthorized' });
  db.prepare("UPDATE collection_comments SET status='deleted' WHERE id=?").run(req.params.id);
  res.json({ ok: true });
});
app.post('/admin/collections/:id/private', (req, res) => {
  if ((req.headers['x-admin-key'] || req.query.key) !== process.env.ADMIN_KEY) return res.status(401).json({ error: 'Unauthorized' });
  db.prepare("UPDATE collections SET visibility='private' WHERE id=?").run(req.params.id);
  res.json({ ok: true });
});

app.get('/collections', (req, res) => {
  const rows = db.prepare(`SELECT c.slug, c.name, c.description, c.owner_email, (SELECT COUNT(*) FROM collection_items i WHERE i.collection_id=c.id AND i.hidden=0) n,
    (SELECT photos FROM collection_items i WHERE i.collection_id=c.id AND i.hidden=0 ORDER BY i.created_at LIMIT 1) ph FROM collections c WHERE c.visibility='public' ORDER BY c.created_at DESC LIMIT 200`).all().filter(r => r.n > 0);
  const cards = rows.map(r => { let ph = []; try { ph = JSON.parse(r.ph || '[]'); } catch (e) {}
    return `<a class="pc" href="/c/${escH(r.slug)}"><div class="im">${ph[0] ? `<img src="${escH(ph[0])}" alt="${escH(r.name)}" loading="lazy">` : ''}</div><div class="bd"><div class="tt">${escH(r.name)}</div><div class="mt">${r.n} piece${r.n === 1 ? '' : 's'} · ${escH(colOwnerName(r.owner_email))}</div><div class="mt">${escH((r.description || '').slice(0, 100))}</div></div></a>`; }).join('');
  res.setHeader('Content-Type', 'text/html');
  res.send(shopShell({
    title: 'Collector Collections of Native American Art | Heirloom Trades',
    desc: 'Browse collections of Native American art shared by collectors: pottery, weavings, jewelry and baskets, with the story and details of each piece.',
    url: `${SITE_URL}/collections`,
    body: `<div class="wide"><div class="hero-index"><div class="eyebrow">Collections</div><h1>Collections shared by collectors</h1><p class="dek">Browse what other collectors hold and talk about the art. <a href="/my-collection">Start your own collection</a>, private or shared. Or read <a href="/stories">featured stories</a> about single pieces.</p></div>${cards ? `<div class="pgrid">${cards}</div>` : '<p class="dek" style="padding-bottom:48px">No shared collections yet. <a href="/my-collection">Be the first to share yours</a>.</p>'}<p class="pnote">Details are as stated by each owner. Heirloom does not certify authenticity.</p></div>`
  }));
});
function colNotFound() { return shopShell({ title: 'Collection not found | Heirloom Trades', desc: 'This collection was not found.', url: `${SITE_URL}/collections`, body: '<div class="wrap"><div class="ahead"><h1>Not found</h1><p class="dek">This collection is private or does not exist. <a href="/collections">Browse shared collections</a>.</p></div></div>' }); }
app.get('/api/featured-collection', (req, res) => {
  try {
    const rows = db.prepare("SELECT i.title, i.category, i.slug AS islug, i.photos, c.slug AS cslug, c.owner_email FROM collection_items i JOIN collections c ON c.id=i.collection_id WHERE c.visibility='public' AND COALESCE(c.feature_home,1)=1 AND i.hidden=0 ORDER BY i.created_at DESC LIMIT 24").all();
    const out = [];
    for (const r of rows) {
      let ph = []; try { ph = JSON.parse(r.photos || '[]'); } catch (e) {}
      if (!ph.length) continue;
      out.push({ title: r.title, category: r.category, photo: ph[0], url: `/c/${r.cslug}/${r.islug}`, owner: colOwnerName(r.owner_email) });
      if (out.length >= 4) break;
    }
    res.set('Cache-Control', 'public, max-age=120').json({ items: out });
  } catch (e) { res.json({ items: [] }); }
});
app.get('/c/:slug', (req, res) => {
  const c = db.prepare("SELECT * FROM collections WHERE slug=? AND visibility='public'").get(req.params.slug);
  if (!c) return res.status(404).send(colNotFound());
  const items = db.prepare('SELECT * FROM collection_items WHERE collection_id=? AND hidden=0 ORDER BY created_at DESC').all(c.id);
  const owner = colOwnerName(c.owner_email);
  const cards = items.map(i => { let ph = []; try { ph = JSON.parse(i.photos || '[]'); } catch (e) {}
    return `<a class="pc" href="/c/${escH(c.slug)}/${escH(i.slug)}"><div class="im">${ph[0] ? `<img src="${escH(ph[0])}" alt="${escH(i.title)}" loading="lazy">` : ''}</div><div class="bd"><div class="tt">${escH(i.title)}</div><div class="mt">${escH([i.category, i.maker_name].filter(Boolean).join(' · '))}</div></div></a>`; }).join('');
  let first = []; try { first = JSON.parse((items[0] || {}).photos || '[]'); } catch (e) {}
  const url = `${SITE_URL}/c/${c.slug}`;
  res.setHeader('Content-Type', 'text/html');
  res.send(shopShell({
    title: `${c.name} by ${owner} | Native American Art Collection | Heirloom Trades`,
    desc: (c.description || `${c.name}: ${items.length} pieces of Native American art shared by ${owner}.`).slice(0, 155), url, image: first[0] ? SITE_URL + first[0] : undefined,
    body: `<div class="wide"><div class="sh-top"><div class="eyebrow">Collection by ${escH(owner)} · ${items.length} piece${items.length === 1 ? '' : 's'}</div><h1>${escH(c.name)}</h1>${c.description ? `<p class="bio">${escH(c.description)}</p>` : ''}</div>
${cards ? `<div class="pgrid">${cards}</div>` : '<p class="dek" style="padding-bottom:48px">No pieces shown yet.</p>'}
${commentsBlock('collection', c.id)}<p class="pnote">Details are as stated by the owner. Heirloom does not certify authenticity. <a href="/collections">More collections</a> · <a href="/my-collection">Start your own</a></p></div>`
  }));
});
app.get('/c/:slug/:item', (req, res) => {
  const c = db.prepare("SELECT * FROM collections WHERE slug=? AND visibility='public'").get(req.params.slug);
  const i = c && db.prepare('SELECT * FROM collection_items WHERE collection_id=? AND slug=? AND hidden=0').get(c.id, req.params.item);
  if (!i) return res.status(404).send(colNotFound());
  let ph = []; try { ph = JSON.parse(i.photos || '[]'); } catch (e) {}
  const owner = colOwnerName(c.owner_email);
  const url = `${SITE_URL}/c/${c.slug}/${i.slug}`;
  const ld = JSON.stringify({ '@context': 'https://schema.org', '@type': 'Article', headline: i.title, author: { '@type': 'Person', name: owner }, publisher: { '@type': 'Organization', name: 'Heirloom Trades' }, datePublished: i.created_at, mainEntityOfPage: url, ...(ph[0] ? { image: SITE_URL + ph[0] } : {}) }).replace(/</g, '\\u003c');
  const rows = { ...i, maker_status: 'unverified' };
  res.setHeader('Content-Type', 'text/html');
  res.send(shopShell({
    title: `${i.title} | ${c.name} | Heirloom Trades`, desc: (i.description || `${i.title}, from ${owner}'s collection.`).slice(0, 155), url, ld, image: ph[0] ? SITE_URL + ph[0] : undefined,
    body: `<div class="wrap"><div class="ahead"><div class="eyebrow"><a href="/c/${escH(c.slug)}">${escH(c.name)}</a> · ${escH(i.category)} · ${escH(owner)}</div><h1>${escH(i.title)}</h1></div><article class="art">
${ph.map((p, n) => `<figure style="margin:0 0 18px"><img src="${escH(p)}" alt="${escH(i.title)}${ph.length > 1 ? ' photo ' + (n + 1) : ''}" style="width:100%;height:auto;display:block"></figure>`).join('')}
${(i.description || '').split(/\n{2,}/).filter(Boolean).map(p => `<p>${escH(p)}</p>`).join('')}${i.design ? `<p><b>Design:</b> ${escH(i.design)}</p>` : ''}${recordHtml(rows)}
${commentsBlock('item', i.id)}<p style="margin-top:24px"><a href="/c/${escH(c.slug)}">Back to the collection</a> · <a class="btn fill" href="/my-collection">Start your own collection</a></p></article></div>`
  }));
});

// Admin CORS preflight for /admin/shops
app.options('/admin/shops*', (req, res) => {
  res.set('Access-Control-Allow-Origin', '*');
  res.set('Access-Control-Allow-Methods', 'GET,POST,PATCH,OPTIONS');
  res.set('Access-Control-Allow-Headers', 'Content-Type,x-admin-key');
  res.sendStatus(204);
});

// PATCH /admin/shops/:id — update shop fields (consign_mode, payment info, etc.)
app.patch('/admin/shops/:id', (req, res) => {
  const key = req.headers['x-admin-key'] || req.query.key;
  if (key !== process.env.ADMIN_KEY) return res.status(401).json({ error: 'Unauthorized' });
  const allowed = ['consign_mode','venmo','paypal','bank_routing','bank_account','status'];
  const updates = []; const vals = [];
  allowed.forEach(f => { if (req.body[f] !== undefined) { updates.push(`${f}=?`); vals.push(req.body[f]); } });
  if (!updates.length) return res.status(400).json({ error: 'Nothing to update' });
  vals.push(req.params.id);
  db.prepare(`UPDATE shop_accounts SET ${updates.join(',')} WHERE id=?`).run(...vals);
  res.set('Access-Control-Allow-Origin', '*');
  res.json({ ok: true });
});

// POST /admin/shops/:id/consign — log a consign drop-off item for a shop
app.post('/admin/shops/:id/consign', (req, res) => {
  const key = req.headers['x-admin-key'] || req.query.key;
  if (key !== process.env.ADMIN_KEY) return res.status(401).json({ error: 'Unauthorized' });
  const shop = db.prepare('SELECT * FROM shop_accounts WHERE id=?').get(req.params.id);
  if (!shop) return res.status(404).json({ error: 'Shop not found' });
  const { item_description, notes } = req.body;
  if (!item_description) return res.status(400).json({ error: 'item_description required' });
  const id = uuidv4();
  db.prepare(`INSERT INTO shop_consign_items (id, shop_id, item_description, notes) VALUES (?,?,?,?)`)
    .run(id, req.params.id, item_description, notes || null);
  res.set('Access-Control-Allow-Origin', '*');
  res.json({ ok: true, item_id: id });
});

// PATCH /admin/shops/consign/:itemId — mark sold, auto-credit wallet
app.patch('/admin/shops/consign/:itemId', (req, res) => {
  const key = req.headers['x-admin-key'] || req.query.key;
  if (key !== process.env.ADMIN_KEY) return res.status(401).json({ error: 'Unauthorized' });
  const item = db.prepare('SELECT * FROM shop_consign_items WHERE id=?').get(req.params.itemId);
  if (!item) return res.status(404).json({ error: 'Not found' });
  const { status, sale_price, notes, listing_id, list_price } = req.body;
  const updates = []; const vals = [];
  if (status) {
    updates.push('status=?'); vals.push(status);
    // When going live, stamp listed_at and record original price
    if (status === 'listed' && !item.listed_at) {
      updates.push('listed_at=?'); vals.push(new Date().toISOString());
    }
  }
  if (listing_id !== undefined) { updates.push('listing_id=?'); vals.push(listing_id); }
  if (list_price !== undefined && !item.original_list_price) {
    const priceCents = Math.round(parseFloat(list_price) * 100);
    updates.push('original_list_price=?'); vals.push(priceCents);
  }
  if (notes !== undefined) { updates.push('notes=?'); vals.push(notes); }
  let shopPayout = null;
  if (sale_price !== undefined && !item.sale_price) {
    const saleCents  = Math.round(parseFloat(sale_price) * 100);
    shopPayout       = Math.round(saleCents * 0.65);
    const platCut    = saleCents - shopPayout;
    updates.push('sale_price=?','shop_payout=?','platform_cut=?');
    vals.push(saleCents, shopPayout, platCut);
  }
  if (!updates.length) return res.status(400).json({ error: 'Nothing to update' });
  vals.push(req.params.itemId);
  db.transaction(() => {
    db.prepare(`UPDATE shop_consign_items SET ${updates.join(',')} WHERE id=?`).run(...vals);
    if (shopPayout) {
      db.prepare(`INSERT INTO shop_wallet_events (id, shop_id, item_id, amount, type, description) VALUES (?,?,?,?,?,?)`)
        .run(uuidv4(), item.shop_id, item.id, shopPayout, 'sale', `Sale: ${item.item_description}`);
      db.prepare(`UPDATE shop_accounts SET wallet_balance=wallet_balance+?, total_earned=total_earned+? WHERE id=?`)
        .run(shopPayout, shopPayout, item.shop_id);
    }
  })();
  res.set('Access-Control-Allow-Origin', '*');
  res.json({ ok: true });
});

// GET /admin/shops/:id/consign — list consign items for a shop
app.get('/admin/shops/:id/consign', (req, res) => {
  const key = req.headers['x-admin-key'] || req.query.key;
  if (key !== process.env.ADMIN_KEY) return res.status(401).json({ error: 'Unauthorized' });
  const items = db.prepare(`SELECT * FROM shop_consign_items WHERE shop_id=? ORDER BY created_at DESC`).all(req.params.id)
    .map(i => {
      // Compute time-based discount: starts at 60 days listed, 10% per 30 days, max 50%
      let discount_pct = 0;
      let discounted_price = null;
      if (i.listed_at && i.original_list_price && i.status === 'listed') {
        const daysSinceListed = (Date.now() - new Date(i.listed_at).getTime()) / (1000 * 60 * 60 * 24);
        if (daysSinceListed >= 60) {
          const monthsOver = Math.floor((daysSinceListed - 60) / 30) + 1;
          discount_pct = Math.min(monthsOver * 10, 50);
          discounted_price = Math.round(i.original_list_price * (1 - discount_pct / 100)) / 100;
        }
      }
      return {
        ...i,
        sale_price: i.sale_price ? i.sale_price/100 : null,
        shop_payout: i.shop_payout ? i.shop_payout/100 : null,
        platform_cut: i.platform_cut ? i.platform_cut/100 : null,
        original_list_price: i.original_list_price ? i.original_list_price/100 : null,
        discount_pct,
        discounted_price,
      };
    });
  res.set('Access-Control-Allow-Origin', '*');
  res.json({ items });
});

// POST /admin/shops/:id/payout — record payout, deduct wallet
app.post('/admin/shops/:id/payout', (req, res) => {
  const key = req.headers['x-admin-key'] || req.query.key;
  if (key !== process.env.ADMIN_KEY) return res.status(401).json({ error: 'Unauthorized' });
  const shop = db.prepare('SELECT * FROM shop_accounts WHERE id=?').get(req.params.id);
  if (!shop) return res.status(404).json({ error: 'Shop not found' });
  const { amount, method, method_detail, notes } = req.body;
  if (!amount || !method) return res.status(400).json({ error: 'amount and method required' });
  const amountCents = Math.round(parseFloat(amount) * 100);
  if (amountCents > shop.wallet_balance) return res.status(400).json({ error: 'Amount exceeds wallet balance' });
  db.transaction(() => {
    db.prepare(`INSERT INTO shop_payouts (id, shop_id, amount, method, method_detail, notes) VALUES (?,?,?,?,?,?)`)
      .run(uuidv4(), req.params.id, amountCents, method, method_detail||null, notes||null);
    db.prepare(`INSERT INTO shop_wallet_events (id, shop_id, amount, type, description) VALUES (?,?,?,?,?)`)
      .run(uuidv4(), req.params.id, -amountCents, 'payout', `Payout via ${method}${method_detail?' — '+method_detail:''}`);
    db.prepare(`UPDATE shop_accounts SET wallet_balance=wallet_balance-? WHERE id=?`).run(amountCents, req.params.id);
  })();
  res.set('Access-Control-Allow-Origin', '*');
  res.json({ ok: true });
});

// ── STRIPE CONNECT INVITES ───────────────────────────────────────────────────
// Shared helper — creates Stripe Connect account + sends onboarding link via email
async function sendStripeInvite({ entityType, entityId, email, name }) {
  // Create Stripe Express account
  const account = await stripe.accounts.create({
    type: 'express',
    email,
    capabilities: { transfers: { requested: true } },
    metadata: { goodkit_entity_type: entityType, goodkit_entity_id: entityId }
  });

  // Generate onboarding link
  const accountLink = await stripe.accountLinks.create({
    account: account.id,
    refresh_url: `${process.env.FRONTEND_URL || 'https://heirloomtrades.com'}/stripe-refresh`,
    return_url:  `${process.env.FRONTEND_URL || 'https://heirloomtrades.com'}/stripe-complete`,
    type: 'account_onboarding',
  });

  // Store account ID + pending status
  if (entityType === 'shop') {
    db.prepare(`UPDATE shop_accounts SET stripe_account_id=?, stripe_status='stripe_pending' WHERE id=?`).run(account.id, entityId);
  } else if (entityType === 'athlete') {
    db.prepare(`UPDATE pro_consign_athletes SET stripe_account_id=?, stripe_status='stripe_pending' WHERE id=?`).run(account.id, entityId);
  } else if (entityType === 'ccx_team') {
    db.prepare(`UPDATE ccx_teams SET stripe_account_id=?, stripe_status='stripe_pending' WHERE id=?`).run(account.id, entityId);
  }

  // Send onboarding email
  await resend.emails.send({
    from: `Heirloom <noreply@${MAIL_DOMAIN}>`,
    to: email,
    subject: 'Set up your Heirloom payouts',
    html: `
      <div style="font-family:sans-serif;max-width:520px;margin:0 auto;">
        <img src="https://heirloomtrades.com/logo.png" alt="Heirloom" style="height:36px;margin-bottom:24px;">
        <h2 style="margin:0 0 12px;">Hi ${name},</h2>
        <p style="color:#444;line-height:1.6;">You've been set up as a seller on <strong>Heirloom</strong> — a marketplace for Native American art resale. To receive direct deposits from your sales, complete your Stripe payout profile:</p>
        <a href="${accountLink.url}" style="display:inline-block;margin:20px 0;padding:14px 28px;background:#E85D26;color:#fff;border-radius:8px;text-decoration:none;font-weight:700;font-size:15px;">Complete Payout Setup →</a>
        <p style="color:#888;font-size:13px;">This link expires in 24 hours. Once complete, your sales proceeds will deposit directly to your bank account automatically.</p>
        <p style="color:#888;font-size:13px;">Questions? Reply to this email or reach us at <a href="mailto:${SUPPORT_EMAIL}">${SUPPORT_EMAIL}</a></p>
      </div>`
  });

  return account.id;
}

// ── PARTNER LOGO UPLOAD ───────────────────────────────────────────────────────
// POST /admin/logo-upload?entity=shop|athlete|ccx_team&id=<id>
// Accepts multipart/form-data with field "logo"
app.post('/admin/logo-upload', adminAuth, multer({ storage: multer.memoryStorage(), limits: { fileSize: 5 * 1024 * 1024 } }).single('logo'), async (req, res) => {
  const { entity, id } = req.query;
  if (!entity || !id) return res.status(400).json({ error: 'entity and id required' });
  if (!req.file) return res.status(400).json({ error: 'No file uploaded' });

  const ext  = path.extname(req.file.originalname).toLowerCase() || '.png';
  const key  = `logos/${entity}/${id}${ext}`;
  let logoUrl;

  try {
    // Upload to S3 if configured, otherwise save locally
    if (process.env.AWS_BUCKET) {
      const s3 = new S3Client({ region: process.env.AWS_REGION || 'us-east-2' });
      await s3.send(new PutObjectCommand({
        Bucket: process.env.AWS_BUCKET,
        Key: key,
        Body: req.file.buffer,
        ContentType: req.file.mimetype,
        ACL: 'public-read'
      }));
      logoUrl = `https://${process.env.AWS_BUCKET}.s3.amazonaws.com/${key}`;
    } else {
      // Local fallback — save to /uploads/logos/
      const dir = path.join(__dirname, 'uploads', 'logos', entity);
      fs.mkdirSync(dir, { recursive: true });
      fs.writeFileSync(path.join(dir, `${id}${ext}`), req.file.buffer);
      logoUrl = `/uploads/logos/${entity}/${id}${ext}`;
    }

    if (entity === 'shop')            db.prepare(`UPDATE shop_accounts SET logo_url=? WHERE id=?`).run(logoUrl, id);
    else if (entity === 'athlete')    db.prepare(`UPDATE pro_consign_athletes SET logo_url=? WHERE id=?`).run(logoUrl, id);
    else if (entity === 'ccx_team')   db.prepare(`UPDATE ccx_teams SET logo_url=? WHERE id=?`).run(logoUrl, id);
    else return res.status(400).json({ error: 'Unknown entity type' });

    res.set('Access-Control-Allow-Origin', '*');
    res.json({ ok: true, logo_url: logoUrl });
  } catch(e) { res.status(500).json({ error: e.message }); }
});

// Middleware shorthand used above
function adminAuth(req, res, next) {
  const key = req.headers['x-admin-key'] || req.query.key;
  if (key !== process.env.ADMIN_KEY) return res.status(401).json({ error: 'Unauthorized' });
  next();
}

// ── REVIEW QUEUE (trust layer) ───────────────────────────────────────────────
app.get('/admin/review-queue', adminAuth, (req, res) => {
  const rows = db.prepare("SELECT * FROM listings WHERE status='pending_review' ORDER BY created_at ASC").all();
  const esc = s => String(s ?? '').replace(/[&<>"]/g, c => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;' }[c]));
  const key = esc(req.query.key || req.headers['x-admin-key'] || '');
  const cards = rows.map(l => {
    const photos = JSON.parse(l.photos || '[]').map(p => `<img src="${esc(p)}" style="height:140px;border-radius:6px;margin-right:6px">`).join('');
    return `<section style="border:1px solid #ccb;border-radius:10px;padding:16px;margin:16px 0;background:#fffbf2">
      <div>${photos}</div>
      <h3 style="margin:10px 0 4px">${esc(l.title)} <small>$${(l.price/100).toFixed(2)}</small></h3>
      <p><b>Category:</b> ${esc(l.category)} · <b>Condition:</b> ${esc(l.condition)}</p>
      <p><b>Maker (seller-stated):</b> ${esc(l.maker_name || 'unknown')} · <b>Tribe/Pueblo:</b> ${esc(l.tribe_affiliation || '-')} · <b>Year:</b> ${esc(l.year_made || '-')}</p>
      <p><b>Materials:</b> ${esc(l.materials || '-')} · <b>Size:</b> ${esc(l.dimensions || '-')}</p>
      <p><b>Provenance:</b> ${esc(l.provenance)}</p>
      <p><b>Heirloom Record (seller-stated):</b> ${esc(recordRows(l).filter(([k]) => ['How the maker is known','Signature or mark','How it was made','Repairs or restoration','Paperwork'].includes(k)).map(([k, v]) => k + ': ' + v).join(' · ') || 'none given')}</p>
      <p><b>Description:</b> ${esc(l.description)}</p>
      ${l.review_notes ? `<p style="color:#a9472b"><b>${esc(l.review_notes)}</b></p>` : ''}
      <p><b>Seller:</b> ${esc(l.seller_name)} &lt;${esc(l.seller_email)}&gt;</p>
      <textarea id="n-${l.id}" placeholder="Notes to seller (required for reject)" style="width:100%;height:60px"></textarea>
      <label><input type="checkbox" id="v-${l.id}"> Maker verified (I have documentation)</label><br><br>
      <button onclick="act('${l.id}','approve')">Approve</button>
      <button onclick="act('${l.id}','reject')">Reject</button>
    </section>`;
  }).join('') || '<p>Queue is empty.</p>';
  res.send(`<!doctype html><meta name="viewport" content="width=device-width,initial-scale=1"><title>Review queue</title>
    <body style="font-family:Georgia,serif;max-width:860px;margin:24px auto;padding:0 16px;background:#F4ECDD;color:#1B1613">
    <h2>Review queue (${rows.length})</h2>${cards}
    <script>
    async function act(id, action){
      const notes=document.getElementById('n-'+id).value, verified=document.getElementById('v-'+id).checked;
      const r=await fetch('/admin/listings/'+id+'/review',{method:'POST',headers:{'Content-Type':'application/json','x-admin-key':'${key}'},body:JSON.stringify({action,notes,maker_verified:verified})});
      const j=await r.json(); if(!r.ok){alert(j.error||'Failed');return;} location.reload();
    }
    </script></body>`);
});

app.post('/admin/listings/:id/review', adminAuth, async (req, res) => {
  try {
    const { action, notes, maker_verified } = req.body || {};
    const l = db.prepare("SELECT * FROM listings WHERE id=? AND status='pending_review'").get(req.params.id);
    if (!l) return res.status(404).json({ error: 'Listing not found or not pending review' });
    if (action === 'approve') {
      db.prepare("UPDATE listings SET status='approved', maker_status=?, review_notes=?, reviewed_at=datetime('now') WHERE id=?")
        .run(maker_verified ? 'verified' : 'unverified', notes || null, l.id);
      const live = db.prepare("SELECT * FROM listings WHERE id=?").get(l.id);
      try { await fireListingAlerts(live); } catch (e) { console.warn('alerts failed', e.message); }
      try { await sendEmail(l.seller_email, `[Heirloom] Your listing is live: ${l.title}`, `Your listing "${l.title}" passed review and is now live.`); } catch (e) {}
      return res.json({ ok: true, status: 'approved' });
    }
    if (action === 'reject') {
      if (!notes || !notes.trim()) return res.status(400).json({ error: 'Notes are required when rejecting so the seller knows why.' });
      db.prepare("UPDATE listings SET status='rejected', review_notes=?, reviewed_at=datetime('now') WHERE id=?").run(notes.trim(), l.id);
      try { await sendEmail(l.seller_email, `[Heirloom] Listing not approved: ${l.title}`, `We could not approve "${l.title}".\n\nReason: ${notes.trim()}\n\nYou are welcome to fix this and resubmit.`); } catch (e) {}
      return res.json({ ok: true, status: 'rejected' });
    }
    res.status(400).json({ error: 'action must be approve or reject' });
  } catch (e) { res.status(500).json({ error: e.message }); }
});

// POST /admin/shops/:id/stripe-invite
app.post('/admin/shops/:id/stripe-invite', async (req, res) => {
  const key = req.headers['x-admin-key'] || req.query.key;
  if (key !== process.env.ADMIN_KEY) return res.status(401).json({ error: 'Unauthorized' });
  const shop = db.prepare('SELECT * FROM shop_accounts WHERE id=?').get(req.params.id);
  if (!shop) return res.status(404).json({ error: 'Shop not found' });
  try {
    const acctId = await sendStripeInvite({ entityType: 'shop', entityId: shop.id, email: shop.contact_email, name: shop.shop_name });
    res.set('Access-Control-Allow-Origin', '*');
    res.json({ ok: true, stripe_account_id: acctId });
  } catch(e) { res.status(500).json({ error: e.message }); }
});

// POST /admin/pro-consign/athletes/:id/stripe-invite
app.post('/admin/pro-consign/athletes/:id/stripe-invite', async (req, res) => {
  const key = req.headers['x-admin-key'] || req.query.key;
  if (key !== process.env.ADMIN_KEY) return res.status(401).json({ error: 'Unauthorized' });
  const athlete = db.prepare('SELECT * FROM pro_consign_athletes WHERE id=?').get(req.params.id);
  if (!athlete) return res.status(404).json({ error: 'Athlete not found' });
  try {
    const acctId = await sendStripeInvite({ entityType: 'athlete', entityId: athlete.id, email: athlete.email, name: athlete.name });
    res.set('Access-Control-Allow-Origin', '*');
    res.json({ ok: true, stripe_account_id: acctId });
  } catch(e) { res.status(500).json({ error: e.message }); }
});

// POST /admin/ccx/:teamId/stripe-invite
app.post('/admin/ccx/:teamId/stripe-invite', async (req, res) => {
  const key = req.headers['x-admin-key'] || req.query.key;
  if (key !== process.env.ADMIN_KEY) return res.status(401).json({ error: 'Unauthorized' });
  const team = db.prepare('SELECT * FROM ccx_teams WHERE id=?').get(req.params.teamId);
  if (!team) return res.status(404).json({ error: 'Team not found' });
  try {
    const acctId = await sendStripeInvite({ entityType: 'ccx_team', entityId: team.id, email: team.captain_email, name: team.team_name });
    res.set('Access-Control-Allow-Origin', '*');
    res.json({ ok: true, stripe_account_id: acctId });
  } catch(e) { res.status(500).json({ error: e.message }); }
});

// ── PRO ATHLETE SHOPS ────────────────────────────────────────────────────────
// Same mechanics as team stores (shop_accounts + seller_sessions with account_type='shop')
// but shop_type='pro_athlete'. Fee: 65% athlete / 35% Heirloom (same as shops).
// Public storefront lives at /shop/:slug (reuses same route).

// POST /admin/pro-athletes/create — create a verified pro athlete shop
app.post('/admin/pro-athletes/create', async (req, res) => {
  const key = req.headers['x-admin-key'] || req.query.key;
  if (key !== process.env.ADMIN_KEY) return res.status(401).json({ error: 'Unauthorized' });

  const { athlete_name, slug, contact_name, contact_email,
          ship_name, ship_street1, ship_city, ship_state, ship_zip, ship_phone } = req.body;

  if (!athlete_name || !slug || !contact_name || !contact_email) {
    return res.status(400).json({ error: 'athlete_name, slug, contact_name, contact_email required' });
  }
  if (!/^[a-z0-9-]+$/.test(slug)) {
    return res.status(400).json({ error: 'slug must be lowercase letters, numbers, and hyphens only' });
  }

  const existing = db.prepare('SELECT id FROM shop_accounts WHERE slug = ?').get(slug);
  if (existing) return res.status(409).json({ error: 'Slug already taken' });

  const shopId = uuidv4();
  db.prepare(`
    INSERT INTO shop_accounts (id, shop_name, slug, contact_name, contact_email,
      ship_name, ship_street1, ship_city, ship_state, ship_zip, ship_phone, shop_type)
    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'pro_athlete')
  `).run(shopId, athlete_name, slug, contact_name, contact_email,
    ship_name || null, ship_street1 || null, ship_city || null,
    ship_state || null, ship_zip || null, ship_phone || null);

  const sessionToken = uuidv4();
  db.prepare(`
    INSERT INTO seller_sessions (id, token, email, created_at, used, account_type, shop_slug)
    VALUES (?, ?, ?, datetime('now'), 1, 'pro_athlete', ?)
  `).run(uuidv4(), sessionToken, contact_email, slug);

  const loginLink = `${SITE_URL}/sell?token=${sessionToken}`;

  try {
    await sendPartnerWelcome({ to: contact_email, recipientName: contact_name, entityName: athlete_name, entityType: 'pro_athlete', loginLink });
  } catch(e) { console.error('[pro-athletes/create] welcome email failed:', e.message); }

  res.json({ ok: true, shop_id: shopId, slug, storefront: `${SITE_URL}/shop/${slug}`, login_link: loginLink });
});

// GET /admin/pro-athletes — list all pro athlete shops
app.get('/admin/pro-athletes', (req, res) => {
  const key = req.headers['x-admin-key'] || req.query.key;
  if (key !== process.env.ADMIN_KEY) return res.status(401).json({ error: 'Unauthorized' });

  const athletes = db.prepare(`
    SELECT sa.*, COUNT(l.id) as listing_count,
           COALESCE(SUM(CASE WHEN s.status IN ('paid_out','delivered') THEN s.amount ELSE 0 END) / 100.0, 0) as total_sold
    FROM shop_accounts sa
    LEFT JOIN seller_sessions ss ON ss.shop_slug = sa.slug AND ss.account_type = 'shop'
    LEFT JOIN listings l ON l.seller_email = ss.email
    LEFT JOIN sales s ON s.listing_id = l.id
    WHERE sa.shop_type = 'pro_athlete'
    GROUP BY sa.id
    ORDER BY sa.created_at DESC
  `).all();

  res.set('Access-Control-Allow-Origin', '*');
  res.json({ athletes });
});

// ── PRO CONSIGNMENT (DROP-OFF) ───────────────────────────────────────────────
// Local pro athletes drop off gear; Heirloom photographs, lists, ships.
// Fee: 75% athlete / 25% Heirloom. No Stripe account needed for athlete.
// Admin creates the listing under Heirloom's own seller account.

// POST /admin/pro-consign/items — log a new drop-off item
app.post('/admin/pro-consign/items', (req, res) => {
  const key = req.headers['x-admin-key'] || req.query.key;
  if (key !== process.env.ADMIN_KEY) return res.status(401).json({ error: 'Unauthorized' });

  const { athlete_id, athlete_name, athlete_email, athlete_phone, item_description, notes } = req.body;
  if (!athlete_name || !item_description) {
    return res.status(400).json({ error: 'athlete_name and item_description required' });
  }

  const id = uuidv4();
  db.prepare(`
    INSERT INTO pro_consign_items (id, athlete_id, athlete_name, athlete_email, athlete_phone, item_description, notes)
    VALUES (?, ?, ?, ?, ?, ?, ?)
  `).run(id, athlete_id || null, athlete_name, athlete_email || '', athlete_phone || null, item_description, notes || null);

  res.json({ ok: true, consign_id: id });
});

// PATCH /admin/pro-consign/items/:id — update status, link listing, record sale/payout
app.patch('/admin/pro-consign/items/:id', (req, res) => {
  const key = req.headers['x-admin-key'] || req.query.key;
  if (key !== process.env.ADMIN_KEY) return res.status(401).json({ error: 'Unauthorized' });

  const item = db.prepare('SELECT * FROM pro_consign_items WHERE id=?').get(req.params.id);
  if (!item) return res.status(404).json({ error: 'Not found' });

  const { status, listing_id, sale_price, notes } = req.body;
  const updates = [];
  const vals = [];

  if (status) { updates.push('status=?'); vals.push(status); }
  if (listing_id) { updates.push('listing_id=?'); vals.push(listing_id); }
  if (notes !== undefined) { updates.push('notes=?'); vals.push(notes); }
  let saleCents = null, athletePayout = null, platformCut = null;
  if (sale_price !== undefined) {
    saleCents    = Math.round(parseFloat(sale_price) * 100);
    athletePayout = Math.round(saleCents * 0.75);
    platformCut   = saleCents - athletePayout;
    updates.push('sale_price=?', 'athlete_payout=?', 'platform_cut=?');
    vals.push(saleCents, athletePayout, platformCut);
  }
  if (status === 'paid_out') { updates.push("paid_at=datetime('now')"); }

  if (!updates.length) return res.status(400).json({ error: 'Nothing to update' });

  vals.push(req.params.id);

  // If sale price being set and item has an athlete_id, credit their wallet
  db.transaction(() => {
    db.prepare(`UPDATE pro_consign_items SET ${updates.join(',')} WHERE id=?`).run(...vals);
    if (saleCents && item.athlete_id && !item.sale_price) {
      // Only credit once (item.sale_price was null before this update)
      db.prepare(`INSERT INTO pro_consign_wallet_events (id, athlete_id, item_id, amount, type, description) VALUES (?,?,?,?,?,?)`)
        .run(uuidv4(), item.athlete_id, req.params.id, athletePayout, 'sale', `Sale: ${item.item_description}`);
      db.prepare(`UPDATE pro_consign_athletes SET wallet_balance=wallet_balance+?, total_earned=total_earned+? WHERE id=?`)
        .run(athletePayout, athletePayout, item.athlete_id);
    }
  })();

  res.json({ ok: true });
});

// GET /admin/pro-consign/items — list all consignment items
app.get('/admin/pro-consign/items', (req, res) => {
  const key = req.headers['x-admin-key'] || req.query.key;
  if (key !== process.env.ADMIN_KEY) return res.status(401).json({ error: 'Unauthorized' });

  const items = db.prepare(`
    SELECT * FROM pro_consign_items ORDER BY created_at DESC
  `).all().map(i => ({
    ...i,
    sale_price:      i.sale_price      ? i.sale_price / 100      : null,
    athlete_payout:  i.athlete_payout  ? i.athlete_payout / 100  : null,
    platform_cut:    i.platform_cut    ? i.platform_cut / 100     : null,
  }));

  res.set('Access-Control-Allow-Origin', '*');
  res.json({ items });
});

// ── PRO CONSIGN ATHLETE PROFILES & WALLET ────────────────────────────────────

// POST /admin/pro-consign/athletes — create athlete profile
app.post('/admin/pro-consign/athletes', (req, res) => {
  const key = req.headers['x-admin-key'] || req.query.key;
  if (key !== process.env.ADMIN_KEY) return res.status(401).json({ error: 'Unauthorized' });
  const { name, email, phone, address, city, state, zip, venmo, paypal, bank_routing, bank_account, notes } = req.body;
  if (!name || !email) return res.status(400).json({ error: 'name and email required' });
  const id = uuidv4();
  try {
    db.prepare(`
      INSERT INTO pro_consign_athletes (id, name, email, phone, address, city, state, zip, venmo, paypal, bank_routing, bank_account, notes)
      VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)
    `).run(id, name, email, phone||null, address||null, city||null, state||null, zip||null, venmo||null, paypal||null, bank_routing||null, bank_account||null, notes||null);
    res.json({ ok: true, athlete_id: id });
    // Fire welcome email after responding (non-blocking)
    sendPartnerWelcome({ to: email, recipientName: name, entityName: name, entityType: 'consign_athlete', loginLink: null })
      .catch(e => console.error('[pro-consign/athletes] welcome email failed:', e.message));
  } catch(e) {
    if (e.message.includes('UNIQUE')) return res.status(400).json({ error: 'Athlete with that email already exists' });
    throw e;
  }
});

// GET /admin/pro-consign/athletes — list all athletes with wallet balances
app.get('/admin/pro-consign/athletes', (req, res) => {
  const key = req.headers['x-admin-key'] || req.query.key;
  if (key !== process.env.ADMIN_KEY) return res.status(401).json({ error: 'Unauthorized' });
  const athletes = db.prepare(`SELECT * FROM pro_consign_athletes ORDER BY name`).all().map(a => ({
    ...a,
    wallet_balance: (a.wallet_balance || 0) / 100,
    total_earned:   (a.total_earned   || 0) / 100,
  }));
  res.set('Access-Control-Allow-Origin', '*');
  res.json({ athletes });
});

// PATCH /admin/pro-consign/athletes/:id — update profile/payment info
app.patch('/admin/pro-consign/athletes/:id', (req, res) => {
  const key = req.headers['x-admin-key'] || req.query.key;
  if (key !== process.env.ADMIN_KEY) return res.status(401).json({ error: 'Unauthorized' });
  const fields = ['name','email','phone','address','city','state','zip','venmo','paypal','bank_routing','bank_account','notes','status'];
  const updates = []; const vals = [];
  fields.forEach(f => { if (req.body[f] !== undefined) { updates.push(`${f}=?`); vals.push(req.body[f]); } });
  if (!updates.length) return res.status(400).json({ error: 'Nothing to update' });
  vals.push(req.params.id);
  db.prepare(`UPDATE pro_consign_athletes SET ${updates.join(',')} WHERE id=?`).run(...vals);
  res.json({ ok: true });
});

// POST /admin/pro-consign/athletes/:id/payout — record a payout, deduct from wallet
app.post('/admin/pro-consign/athletes/:id/payout', (req, res) => {
  const key = req.headers['x-admin-key'] || req.query.key;
  if (key !== process.env.ADMIN_KEY) return res.status(401).json({ error: 'Unauthorized' });
  const { amount, method, method_detail, notes } = req.body;
  if (!amount || !method) return res.status(400).json({ error: 'amount and method required' });
  const athlete = db.prepare('SELECT * FROM pro_consign_athletes WHERE id=?').get(req.params.id);
  if (!athlete) return res.status(404).json({ error: 'Athlete not found' });
  const amountCents = Math.round(parseFloat(amount) * 100);
  if (amountCents > athlete.wallet_balance) return res.status(400).json({ error: 'Amount exceeds wallet balance' });
  const payoutId = uuidv4();
  const eventId  = uuidv4();
  db.transaction(() => {
    db.prepare(`INSERT INTO pro_consign_payouts (id, athlete_id, amount, method, method_detail, notes) VALUES (?,?,?,?,?,?)`)
      .run(payoutId, req.params.id, amountCents, method, method_detail||null, notes||null);
    db.prepare(`INSERT INTO pro_consign_wallet_events (id, athlete_id, amount, type, description) VALUES (?,?,?,?,?)`)
      .run(eventId, req.params.id, -amountCents, 'payout', `Payout via ${method}${method_detail ? ' — '+method_detail : ''}`);
    db.prepare(`UPDATE pro_consign_athletes SET wallet_balance=wallet_balance-? WHERE id=?`).run(amountCents, req.params.id);
  })();
  res.json({ ok: true, payout_id: payoutId });
});

// GET /admin/pro-consign/athletes/:id/history — wallet event log
app.get('/admin/pro-consign/athletes/:id/history', (req, res) => {
  const key = req.headers['x-admin-key'] || req.query.key;
  if (key !== process.env.ADMIN_KEY) return res.status(401).json({ error: 'Unauthorized' });
  const events = db.prepare(`SELECT * FROM pro_consign_wallet_events WHERE athlete_id=? ORDER BY created_at DESC`).all(req.params.id)
    .map(e => ({ ...e, amount: e.amount / 100 }));
  const payouts = db.prepare(`SELECT * FROM pro_consign_payouts WHERE athlete_id=? ORDER BY paid_at DESC`).all(req.params.id)
    .map(p => ({ ...p, amount: p.amount / 100 }));
  res.set('Access-Control-Allow-Origin', '*');
  res.json({ events, payouts });
});

// ── COMMUNITY ROUTES ──────────────────────────────────────────────────────────

// GET /api/communities — list all active communities
app.get('/api/communities', (req, res) => {
  const communities = db.prepare(`SELECT * FROM communities WHERE status='active' ORDER BY name`).all();
  res.json(communities);
});

// GET /api/communities/:slug — single community + featured listings
app.get('/api/communities/:slug', (req, res) => {
  const community = db.prepare(`SELECT * FROM communities WHERE slug=? AND status='active'`).get(req.params.slug);
  if (!community) return res.status(404).json({ error: 'Community not found' });
  const rawListings = db.prepare(`
    SELECT l.*, ss.account_type FROM listings l
    LEFT JOIN seller_sessions ss ON ss.email=l.seller_email AND ss.used=1 AND ss.account_type IS NOT NULL
    WHERE l.community_id=? AND l.status='approved'
    ORDER BY CASE WHEN l.id IN (SELECT value FROM json_each(?)) THEN 0 ELSE 1 END, l.created_at DESC
  `).all(community.id, community.featured_listing_ids || '[]');
  const listings = rawListings.map(l => ({
    ...l,
    photos:            JSON.parse(l.photos || '[]'),
    price:             l.price / 100,
    shipping_estimate: (l.shipping_estimate || 0) / 100,
    split:             calculateSplit(l.price, l.shipping_estimate || 0, null, l.account_type || 'individual'),
    label:             getLabelTier(l.weight_oz)
  }));
  res.json({ community, listings });
});

// GET /api/communities/:slug/listings — listings for a community (for marketplace filter)
app.get('/api/communities/:slug/listings', (req, res) => {
  const community = db.prepare(`SELECT id FROM communities WHERE slug=? AND status='active'`).get(req.params.slug);
  if (!community) return res.status(404).json({ error: 'Not found' });
  const rawListings = db.prepare(`
    SELECT l.*, ss.account_type FROM listings l
    LEFT JOIN seller_sessions ss ON ss.email=l.seller_email AND ss.used=1 AND ss.account_type IS NOT NULL
    WHERE l.community_id=? AND l.status='approved' ORDER BY l.created_at DESC
  `).all(community.id);
  const listings = rawListings.map(l => ({
    ...l,
    photos:            JSON.parse(l.photos || '[]'),
    price:             l.price / 100,
    shipping_estimate: (l.shipping_estimate || 0) / 100,
    split:             calculateSplit(l.price, l.shipping_estimate || 0, null, l.account_type || 'individual'),
    label:             getLabelTier(l.weight_oz)
  }));
  res.json(listings);
});

// POST /admin/communities/create — admin creates a community
app.post('/admin/communities/create', (req, res) => {
  const key = req.headers['x-admin-key'] || req.body.admin_key;
  if (key !== process.env.ADMIN_KEY) return res.status(403).json({ error: 'Unauthorized' });
  const { name, slug, tagline, logo_url, accent_color, cause_pct, cause_label, admin_email } = req.body;
  if (!name || !slug || !admin_email) return res.status(400).json({ error: 'name, slug, admin_email required' });
  const cleanSlug = slug.toLowerCase().replace(/[^a-z0-9-]/g, '-');
  try {
    const id = uuidv4();
    db.prepare(`
      INSERT INTO communities (id, slug, name, tagline, logo_url, accent_color, cause_pct, cause_label, admin_email)
      VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
    `).run(id, cleanSlug, name, tagline||'', logo_url||'', accent_color||'#E85D26', cause_pct||0, cause_label||'', admin_email);
    res.json({ ok: true, id, slug: cleanSlug });
  } catch(e) {
    if (e.message.includes('UNIQUE')) return res.status(409).json({ error: 'Slug already taken' });
    throw e;
  }
});

// PATCH /admin/communities/:id — update community (logo, colors, featured listings, etc.)
app.patch('/admin/communities/:id', (req, res) => {
  const key = req.headers['x-admin-key'] || req.body.admin_key;
  if (key !== process.env.ADMIN_KEY) return res.status(403).json({ error: 'Unauthorized' });
  const { name, tagline, logo_url, accent_color, cause_pct, cause_label, featured_listing_ids, status } = req.body;
  const community = db.prepare(`SELECT * FROM communities WHERE id=?`).get(req.params.id);
  if (!community) return res.status(404).json({ error: 'Not found' });
  db.prepare(`
    UPDATE communities SET
      name=?, tagline=?, logo_url=?, accent_color=?, cause_pct=?, cause_label=?, featured_listing_ids=?, status=?
    WHERE id=?
  `).run(
    name ?? community.name,
    tagline ?? community.tagline,
    logo_url ?? community.logo_url,
    accent_color ?? community.accent_color,
    cause_pct ?? community.cause_pct,
    cause_label ?? community.cause_label,
    featured_listing_ids ? JSON.stringify(featured_listing_ids) : community.featured_listing_ids,
    status ?? community.status,
    req.params.id
  );
  res.json({ ok: true });
});

// PATCH /admin/communities/:id/members — approve/add a member email
app.post('/admin/communities/:id/members', (req, res) => {
  const key = req.headers['x-admin-key'] || req.body.admin_key;
  if (key !== process.env.ADMIN_KEY) return res.status(403).json({ error: 'Unauthorized' });
  const { email, status } = req.body;
  if (!email) return res.status(400).json({ error: 'email required' });
  try {
    db.prepare(`
      INSERT INTO community_members (id, community_id, email, status) VALUES (?, ?, ?, ?)
      ON CONFLICT(community_id, email) DO UPDATE SET status=excluded.status
    `).run(uuidv4(), req.params.id, email, status || 'approved');
    res.json({ ok: true });
  } catch(e) { throw e; }
});

// GET /admin/communities — list all communities for admin
app.get('/admin/communities', (req, res) => {
  const key = req.headers['x-admin-key'];
  if (key !== process.env.ADMIN_KEY) return res.status(403).json({ error: 'Unauthorized' });
  const communities = db.prepare(`SELECT * FROM communities ORDER BY created_at DESC`).all();
  res.json(communities);
});

// PATCH /listings/:id/community — seller affiliates listing with a community
app.patch('/listings/:id/community', (req, res) => {
  const { community_id, seller_email } = req.body;
  const listing = db.prepare(`SELECT * FROM listings WHERE id=?`).get(req.params.id);
  if (!listing) return res.status(404).json({ error: 'Listing not found' });
  if (listing.seller_email !== seller_email) return res.status(403).json({ error: 'Not your listing' });
  db.prepare(`UPDATE listings SET community_id=? WHERE id=?`).run(community_id || null, req.params.id);
  res.json({ ok: true });
});

// GET /community/:slug — serve branded community page
app.get('/community/:slug', (req, res) => res.sendFile(path.join(__dirname, 'goodkit-community.html')));

// ── START ─────────────────────────────────────────────────────────────────────

// ── Global error handler ──────────────────────────────────────────────────────
app.use((err, req, res, next) => {
  console.error(`[ERROR] ${req.method} ${req.path}:`, err.message || err);
  if (res.headersSent) return next(err);
  const status = err.status || err.statusCode || 500;
  res.status(status).json({
    error: status === 500 ? 'Internal server error' : (err.message || 'Error')
  });
});

// ── Nightly consign discount job ─────────────────────────────────────────────
// Runs once on startup and every 24h. Applies time-based discounts to live
// shop consign listings: 10% off per 30 days after 60 days listed, max 50%.
function applyConsignDiscounts() {
  const liveItems = db.prepare(`
    SELECT * FROM shop_consign_items
    WHERE status='listed' AND listed_at IS NOT NULL AND original_list_price IS NOT NULL AND listing_id IS NOT NULL
  `).all();

  let updated = 0;
  for (const item of liveItems) {
    const daysSinceListed = (Date.now() - new Date(item.listed_at).getTime()) / (1000 * 60 * 60 * 24);
    if (daysSinceListed < 60) continue;
    const monthsOver = Math.floor((daysSinceListed - 60) / 30) + 1;
    const discountPct = Math.min(monthsOver * 10, 50);
    const newPriceCents = Math.round(item.original_list_price * (1 - discountPct / 100));
    const listing = db.prepare(`SELECT price FROM listings WHERE id=?`).get(item.listing_id);
    if (!listing) continue;
    if (listing.price !== newPriceCents) {
      db.prepare(`UPDATE listings SET price=? WHERE id=?`).run(newPriceCents, item.listing_id);
      updated++;
      console.log(`[discount] ${item.item_description} → ${discountPct}% off ($${newPriceCents/100})`);
    }
  }
  if (updated) console.log(`[discount] Applied discounts to ${updated} consign items`);
}

applyConsignDiscounts();
setInterval(applyConsignDiscounts, 24 * 60 * 60 * 1000);
// ─────────────────────────────────────────────────────────────────────────────

// POST /admin/retry-label — regenerate shipping label for a sale (use when label failed at checkout)
app.post('/admin/retry-label', async (req, res) => {
  res.set('Access-Control-Allow-Origin', '*');
  // allowUninsured: true buys the label even if the insurer's fee is not on the rate (use with care).
  // This admin route does not require packing photos; it is the manual override.
  const { adminKey, saleId, allowUninsured } = req.body;
  if (adminKey !== process.env.ADMIN_KEY) return res.status(401).json({ error: 'Unauthorized' });
  try {
    const sale = db.prepare("SELECT * FROM sales WHERE id=?").get(saleId);
    if (!sale) return res.status(404).json({ error: 'Sale not found' });
    const listing = db.prepare("SELECT * FROM listings WHERE id=?").get(sale.listing_id);
    if (!listing) return res.status(404).json({ error: 'Listing not found' });
    // Sends the label to the seller and tracking to the buyer
    const label = await generateLabelForSale(sale, listing, { allowUninsured: !!allowUninsured });
    res.json({ success: true, labelUrl: label.labelUrl, trackingNumber: label.trackingNumber, insured: label.insured, insuranceCost: label.insuranceCost, signature: label.signature });
  } catch(err) { res.status(500).json({ error: err.message }); }
});

app.listen(PORT, () => console.log(`Heirloom Marketplace running on port ${PORT}`));

// Auto-release payouts 72h after delivery (runs hourly)
async function releasePayouts() {
  try {
    // Release only when the 72-hour window after delivery has passed (payout_after) and the
    // buyer has not reported a problem. A reported sale stays held until an admin resolves it.
    const now     = new Date().toISOString();
    const pending = db.prepare("SELECT s.*, l.stripe_account_id FROM sales s JOIN listings l ON s.listing_id=l.id WHERE s.status='delivered' AND s.buyer_flagged=0 AND s.payout_after IS NOT NULL AND s.payout_after<=?").all(now);
    for (const sale of pending) {
      try {
        db.prepare("UPDATE sales SET status='paid_out' WHERE id=?").run(sale.id);
        console.log(`Payout released: ${sale.id}`);
      } catch(err) { console.error(`Payout failed: ${sale.id}`, err.message); }
    }
  } catch(err) { console.error('releasePayouts error:', err.message); }
}
setTimeout(() => { releasePayouts(); setInterval(releasePayouts, 60 * 60 * 1000); }, 15000);

// Nightly backup at 2am UTC
function scheduleNightlyBackup() {
  const now   = new Date();
  const next2 = new Date();
  next2.setUTCHours(2, 0, 0, 0);
  if (next2 <= now) next2.setDate(next2.getDate() + 1);
  const msUntil = next2 - now;
  console.log(`Next backup in ${Math.round(msUntil/1000/60)} minutes`);
  setTimeout(() => { runBackup(); setInterval(runBackup, 24 * 60 * 60 * 1000); }, msUntil);
}
scheduleNightlyBackup();

// ─── Listing lifecycle: re-engagement nudges + auto-expire ─────────────────
// Day 21 — first nudge: still available? option to lower price or mark sold
// Day 28 — final warning: expires in 48h
// Day 30 — auto-deactivate (status → 'expired'), seller can reactivate
async function runListingLifecycle() {
  try {
    const now = Date.now();
    const day21 = new Date(now - 21 * 24 * 60 * 60 * 1000).toISOString();
    const day28 = new Date(now - 28 * 24 * 60 * 60 * 1000).toISOString();
    const day30 = new Date(now - 30 * 24 * 60 * 60 * 1000).toISOString();

    // Auto-expire: active listings older than 30 days with no final-warned reactivation
    const toExpire = db.prepare(`
      SELECT * FROM listings
      WHERE status='approved'
        AND created_at < ?
        AND final_warned_at IS NOT NULL
    `).all(day30);

    for (const l of toExpire) {
      db.prepare("UPDATE listings SET status='expired' WHERE id=?").run(l.id);
      const price = (l.price / 100).toFixed(0);
      const reactivateTokenExpiry = new Date(Date.now() + 30 * 24 * 60 * 60 * 1000).toISOString();
      const reactivateToken = uuidv4();
      db.prepare("INSERT INTO listing_action_tokens (id, listing_id, seller_email, action, token, expires_at) VALUES (?, ?, ?, ?, ?, ?)")
        .run(uuidv4(), l.id, l.seller_email, 'reactivate', reactivateToken, reactivateTokenExpiry);
      const reactivateUrl = `${BASE_URL}/listing/action?token=${reactivateToken}`;
      await sendEmail(l.seller_email, `Your Heirloom listing expired: ${l.title}`, emailTemplate('Listing Expired', `
        <p style="font-size:15px;color:#444;margin:0 0 16px;">Your listing for <strong>${l.title}</strong> ($${price}) was automatically deactivated after 30 days.</p>
        <p style="font-size:15px;color:#444;margin:0 0 20px;">If it's still available, you can reactivate it anytime from your seller dashboard — it takes one click.</p>
        <a href="${reactivateUrl}" style="display:inline-block;background:#1a7a3a;color:#fff;font-weight:700;padding:12px 28px;border-radius:8px;text-decoration:none;font-size:15px;">Reactivate Listing</a>
      `));
      console.log(`[lifecycle] expired listing ${l.id}: ${l.title}`);
    }

    // Day 28 final warning — only listings that already got day-21 nudge, not yet warned
    const toWarn = db.prepare(`
      SELECT * FROM listings
      WHERE status='approved'
        AND created_at < ?
        AND reminded_at IS NOT NULL
        AND final_warned_at IS NULL
    `).all(day28);

    for (const l of toWarn) {
      db.prepare("UPDATE listings SET final_warned_at=? WHERE id=?").run(new Date().toISOString(), l.id);
      const price = (l.price / 100).toFixed(0);
      const tokenExpiry = new Date(Date.now() + 7 * 24 * 60 * 60 * 1000).toISOString();
      const mkActionUrl = (action) => {
        const t = uuidv4();
        db.prepare("INSERT INTO listing_action_tokens (id, listing_id, seller_email, action, token, expires_at) VALUES (?, ?, ?, ?, ?, ?)")
          .run(uuidv4(), l.id, l.seller_email, action, t, tokenExpiry);
        return `${BASE_URL}/listing/action?token=${t}`;
      };
      const urlKeep  = mkActionUrl('still_available');
      const urlLower = mkActionUrl('lower_price');
      const urlSold  = mkActionUrl('mark_sold');
      await sendEmail(l.seller_email, `Your listing expires in 48 hours: ${l.title}`, emailTemplate('Listing Expires Soon ⏰', `
        <p style="font-size:15px;color:#444;margin:0 0 8px;">Your listing for <strong>${l.title}</strong> will automatically deactivate in <strong>48 hours</strong>.</p>
        <p style="font-size:15px;color:#444;margin:0 0 20px;">Tap below to keep it live, lower the price, or mark it sold.</p>
        <div style="display:flex;flex-direction:column;gap:10px;max-width:300px;">
          <a href="${urlKeep}"  style="display:block;background:#1a7a3a;color:#fff;font-weight:700;padding:12px 20px;border-radius:8px;text-decoration:none;font-size:15px;text-align:center;">Keep It Live</a>
          <a href="${urlLower}" style="display:block;background:#f0f0f0;color:#333;font-weight:600;padding:12px 20px;border-radius:8px;text-decoration:none;font-size:15px;text-align:center;">Lower the Price</a>
          <a href="${urlSold}"  style="display:block;background:#fff;border:1px solid #ddd;color:#888;font-weight:500;padding:12px 20px;border-radius:8px;text-decoration:none;font-size:15px;text-align:center;">Mark as Sold</a>
        </div>
        <p style="font-size:12px;color:#aaa;margin:20px 0 0;">Listed at $${price} · ${l.category || 'Native American art'}</p>
      `));
      console.log(`[lifecycle] final warning sent for listing ${l.id}: ${l.title}`);
    }

    // Day 21 first nudge — active listings not yet reminded
    const toNudge = db.prepare(`
      SELECT * FROM listings
      WHERE status='approved'
        AND created_at < ?
        AND reminded_at IS NULL
    `).all(day21);

    for (const l of toNudge) {
      db.prepare("UPDATE listings SET reminded_at=? WHERE id=?").run(new Date().toISOString(), l.id);
      const price = (l.price / 100).toFixed(0);
      const tokenExpiry = new Date(Date.now() + 14 * 24 * 60 * 60 * 1000).toISOString();
      const mkActionUrl = (action) => {
        const t = uuidv4();
        db.prepare("INSERT INTO listing_action_tokens (id, listing_id, seller_email, action, token, expires_at) VALUES (?, ?, ?, ?, ?, ?)")
          .run(uuidv4(), l.id, l.seller_email, action, t, tokenExpiry);
        return `${BASE_URL}/listing/action?token=${t}`;
      };
      const urlAvail = mkActionUrl('still_available');
      const urlLower = mkActionUrl('lower_price');
      const urlSold  = mkActionUrl('mark_sold');
      await sendEmail(l.seller_email, `Still available? Your Heirloom listing: ${l.title}`, emailTemplate('Still Available?', `
        <p style="font-size:15px;color:#444;margin:0 0 6px;">Your <strong>${l.title}</strong> has been listed for 3 weeks at <strong>$${price}</strong>.</p>
        <p style="font-size:15px;color:#444;margin:0 0 20px;">Is it still available? A quick update keeps your listing active and helps buyers know what's current.</p>
        <div style="display:flex;flex-direction:column;gap:10px;max-width:300px;">
          <a href="${urlAvail}" style="display:block;background:#1a7a3a;color:#fff;font-weight:700;padding:12px 20px;border-radius:8px;text-decoration:none;font-size:15px;text-align:center;">✓ Still Available</a>
          <a href="${urlLower}" style="display:block;background:#f5f5f5;color:#333;font-weight:600;padding:12px 20px;border-radius:8px;text-decoration:none;font-size:15px;text-align:center;">💲 Lower the Price</a>
          <a href="${urlSold}"  style="display:block;background:#fff;border:1px solid #ddd;color:#888;font-weight:500;padding:12px 20px;border-radius:8px;text-decoration:none;font-size:15px;text-align:center;">✗ Mark as Sold</a>
        </div>
        <p style="font-size:12px;color:#aaa;margin:20px 0 0;">Listing auto-deactivates in 9 days if no action is taken.</p>
      `));
      console.log(`[lifecycle] day-21 nudge sent for listing ${l.id}: ${l.title}`);
    }

  } catch(err) { console.error('[lifecycle] error:', err.message); }
}

// Run once at startup (after 30s), then every 6 hours
setTimeout(() => { runListingLifecycle(); setInterval(runListingLifecycle, 6 * 60 * 60 * 1000); }, 30000);

// Allow admin to trigger manually
app.post('/admin/listings/lifecycle', (req, res) => {
  const key = req.headers['x-admin-key'] || req.query.key;
  if (key !== process.env.ADMIN_KEY) return res.status(401).json({ error: 'Unauthorized' });
  runListingLifecycle().then(() => res.json({ ok: true, message: 'Lifecycle run complete' }));
});
