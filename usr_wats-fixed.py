#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
بوت تيليجرام لإدارة حتى 1000 حساب واتساب بدون ADB، مع جلسة مستقلة لكل حساب.

هذا ملف Python واحد. عند أول تشغيل ينشئ جسر JavaScript ومجلد Node runtime
ويثبت toxic-baileys تلقائياً. بيانات الجلسات تُحفظ محلياً داخل مجلد data.

المتطلبات:
  - Python 3.9+
  - Node.js 20+
  - python-telegram-bot 21.6

تنبيه: toxic-baileys مكتبة غير رسمية؛ قد تتغير واجهاتها أو تتوقف بسبب تحديثات واتساب.
"""

import os
import re
import json
import asyncio
import logging
import shutil
import subprocess
import io
import html
import sys
import fcntl
from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo
from pathlib import Path
from typing import Optional

try:
    from telegram import Update, InlineKeyboardButton, InlineKeyboardMarkup, ReplyKeyboardMarkup, KeyboardButton, ReplyKeyboardRemove
    from telegram.error import BadRequest
    from telegram.ext import (
        Application, CommandHandler, CallbackQueryHandler, MessageHandler,
        ContextTypes, filters,
    )
except ImportError as exc:
    raise SystemExit(
        "مكتبة تيليجرام غير مثبتة. ثبّتها بالأمر:\n"
        "python3 -m pip install 'python-telegram-bot==21.6'"
    ) from exc

# بيانات البوت التي طلبت وضعها داخل الملف. يمكن تجاوزها بمتغيرات البيئة.
BOT_TOKEN = os.getenv("BOT_TOKEN", "8634822859:AAE2SBFaplE-qtot92a2xmfY6ooaA7OjzZc").strip()
DEVELOPER_ID = int(os.getenv("DEVELOPER_ID", "895746705"))
MAX_ACCOUNTS = 1000
BULK_DELAY_SECONDS = 2.0  # الانتظار ثانيتين بين دفعات الفحص

BASE_DIR = Path(__file__).resolve().parent
RUNTIME_DIR = BASE_DIR / ".whatsapp_runtime"
DATA_DIR = BASE_DIR / "data"
ACCOUNTS_FILE = DATA_DIR / "accounts.json"  # بيانات النسخة القديمة/حساب المطور
ACCOUNTS_BY_USER_DIR = DATA_DIR / "accounts_by_user"
BOT_STATE_FILE = DATA_DIR / "bot_state.json"
try:
    CAIRO_TZ = ZoneInfo("Africa/Cairo")
except Exception:
    CAIRO_TZ = datetime.now().astimezone().tzinfo or timezone.utc
BRIDGE_FILE = RUNTIME_DIR / "whatsapp_bridge.mjs"
PACKAGE_FILE = RUNTIME_DIR / "package.json"
BRIDGE_PKG_VERSION = "1.9.6"  # إصدار toxic-baileys المنشور على npm

logging.basicConfig(
    level=logging.ERROR,
    format="%(asctime)s %(levelname)s %(name)s: %(message)s",
)
for _logger_name in ("httpx", "httpcore", "telegram", "telegram.ext", "whatsapp-accounts-bot"):
    logging.getLogger(_logger_name).setLevel(logging.ERROR)
log = logging.getLogger("whatsapp-accounts-bot")

# كود جسر واتساب مضمّن داخل ملف Python نفسه.
BRIDGE_SOURCE = r'''import makeWASocket, { useMultiFileAuthState } from "toxic-baileys";
import fs from "node:fs";
import path from "node:path";
import readline from "node:readline";

const ROOT = path.resolve("data", "whatsapp_sessions");
fs.mkdirSync(ROOT, { recursive: true });
const sockets = new Map();
const states = new Map();
// احتفظ بمرجع بيانات الاعتماد الحي؛ حالة registered قد تتغير بعد إدخال كود الاقتران.
const authStates = new Map();
const reconnectTimers = new Map();
const reconnectSchedulers = new Map();
const intentionallyDeleted = new Set();
// طلب واحد لكل حساب؛ الحسابات المختلفة تعمل بالتوازي.
const slotQueues = new Map();
const slotGenerations = new Map();
const deletingSlots = new Set();
const reconnectAttempts = new Map();

function out(obj) { process.stdout.write(JSON.stringify(obj) + "\n"); }
function errText(e) { return e?.message || String(e); }
function waLog(message) { process.stderr.write(`[WA] ${message}\n`); }
function withTimeout(promise, timeoutMs, message) {
  let timer;
  return Promise.race([
    Promise.resolve(promise),
    new Promise((_, reject) => {
      timer = setTimeout(() => reject(new Error(message)), timeoutMs);
    })
  ]).finally(() => { if (timer) clearTimeout(timer); });
}
async function waitForSocketOpen(sock, timeoutMs = 40000) {
  const startedAt = Date.now();
  while (Date.now() - startedAt < timeoutMs) {
    if (sock?.ws?.isOpen === true) return true;
    await new Promise((resolve) => setTimeout(resolve, 250));
  }
  return sock?.ws?.isOpen === true;
}
async function slotOperation(key, promise, timeoutMs, message, restartOnTimeout = true) {
  try {
    return await withTimeout(promise, timeoutMs, message);
  } catch (error) {
    if (restartOnTimeout && (errText(error) === message || errText(error).includes(message))) {
      // انتهاء المهلة لا يعني حذف الحساب؛ أعد تشغيل socket مع الاحتفاظ ببيانات الجلسة.
      restartSlotAfterTimeout(key);
    }
    throw error;
  }
}
function disconnectCode(error) {
  return error?.output?.statusCode ?? error?.data?.statusCode ?? error?.statusCode ?? null;
}

function validSlotKey(value) {
  const key = String(value ?? "");
  return /^(?:[1-9]\d{0,2}|1000)$/.test(key) || /^\d{5,20}_(?:[1-9]\d{0,2}|1000)$/.test(key);
}

async function connectSlot(slot, isReconnect = false) {
  const key = String(slot);
  const generationAtStart = slotGenerations.get(key) || 0;
  if (isReconnect) {
    if (intentionallyDeleted.has(key)) throw new Error("تم حذف الحساب أثناء إعادة الاتصال");
  } else {
    intentionallyDeleted.delete(key);
  }

  const dir = path.join(ROOT, key);
  const { state, saveCreds } = await useMultiFileAuthState(dir);
  if ((slotGenerations.get(key) || 0) !== generationAtStart || intentionallyDeleted.has(key)) {
    throw new Error("تم إلغاء عملية فتح اتصال الحساب.");
  }
  const sock = makeWASocket({
    auth: state,
    printQRInTerminal: false,
    markOnlineOnConnect: false,
    syncFullHistory: false,
    connectTimeoutMs: 30000,
    defaultQueryTimeoutMs: 35000,
    keepAliveIntervalMs: 30000
  });

  authStates.set(key, state);
  let saveChain = Promise.resolve();
  let lastSaveError = null;
  let registeredSaveLogged = false;

  // جدولة إعادة الاتصال في مكان واحد حتى لا تنشأ أكثر من محاولة للحساب نفسه.
  // تُستخدم عند إغلاق الاتصال طبيعياً أو عند إجبار socket على الإغلاق بسبب timeout.
  const scheduleReconnect = (code = null) => {
    if (intentionallyDeleted.has(key) || code === 401 || reconnectTimers.has(key)) return;
    const attempt = reconnectAttempts.get(key) || 0;
    const delay = code === 515 ? 1000 : Math.min(1500 * (2 ** attempt), 20000);
    if (code !== 515) reconnectAttempts.set(key, attempt + 1);
    const timer = setTimeout(async () => {
      reconnectTimers.delete(key);
      if (intentionallyDeleted.has(key)) return;
      try {
        await saveChain;
        if (lastSaveError) {
          throw new Error(`لم يتم حفظ بيانات الجلسة قبل إعادة الاتصال: ${errText(lastSaveError)}`);
        }
        if (intentionallyDeleted.has(key)) return;
        if (sockets.get(key) === sock) sockets.delete(key);
        if (authStates.get(key) === state) authStates.delete(key);
        if (reconnectSchedulers.get(key) === scheduleReconnect) reconnectSchedulers.delete(key);
        try { sock.end(undefined); } catch {}
        waLog(`slot ${key}: بدء إعادة الاتصال${code === 515 ? " بعد 515" : ""}; registered=${!!state.creds.registered}`);
        await connectSlot(key, true);
      } catch (e) {
        waLog(`slot ${key}: فشلت إعادة الاتصال: ${errText(e)}`);
      }
    }, delay);
    reconnectTimers.set(key, timer);
  };
  reconnectSchedulers.set(key, scheduleReconnect);

  // احفظ تحديثات الاعتماد بالتتابع. saveCreds من useMultiFileAuthState
  // تقرأ state المحدثة نفسها؛ لا نعتمد على تمرير update كوسيط.
  sock.ev.on("creds.update", () => {
    saveChain = saveChain.then(async () => {
      await saveCreds();
      lastSaveError = null;
      // creds.update يحدث أيضاً أثناء الجلسة الطبيعية (تحديث مفاتيح/اعتمادات).
      // لا تغيّر حالة الاتصال هنا: هذا الحدث لا يعني أن socket انقطع أو عاد للاتصال.
      if (state.creds.registered && !registeredSaveLogged) {
        registeredSaveLogged = true;
        waLog(`slot ${key}: تم حفظ بيانات الجلسة المسجلة`);
      }
    }).catch(error => {
      lastSaveError = error;
      waLog(`slot ${key}: تعذر حفظ بيانات الجلسة: ${errText(error)}`);
    });
  });

  sock.ev.on("connection.update", ({ connection, lastDisconnect, isNewLogin }) => {
    // تجاهل أي أحداث متأخرة من socket قديم بعد إنشاء socket أحدث لنفس الحساب.
    if (sockets.get(key) !== sock) return;
    if (isNewLogin) {
      states.set(key, "connecting");
      // isNewLogin هو تأكيد pair-success؛ أضف حفظاً صريحاً إلى الطابور قبل إعادة التشغيل.
      saveChain = saveChain.then(async () => {
        await saveCreds();
        lastSaveError = null;
        waLog(`slot ${key}: تأكيد الاقتران وحفظ بيانات الاعتماد`);
      }).catch(error => {
        lastSaveError = error;
        waLog(`slot ${key}: فشل حفظ بيانات الاقتران: ${errText(error)}`);
      });
      waLog(`slot ${key}: WhatsApp أكد نجاح الاقتران؛ سيتم إعادة فتح الاتصال`);
    }

    if (connection === "open") {
      states.set(key, "connected");
      reconnectAttempts.delete(key);
      const timer = reconnectTimers.get(key);
      if (timer) clearTimeout(timer);
      reconnectTimers.delete(key);
      waLog(`slot ${key}: الاتصال مفتوح والجلسة جاهزة`);
    }

    if (connection === "close") {
      states.set(key, "disconnected");
      const error = lastDisconnect?.error;
      const code = disconnectCode(error);
      const msg = errText(error || "اتصال واتساب اتقفل");
      waLog(`slot ${key}: connection closed; code=${code ?? "unknown"}; registered=${!!state.creds.registered}; reason=${msg}`);

      // 515 معناها أن واتساب يريد فتح اتصال جديد باستخدام بيانات الاقتران الجديدة.
      // لا نعيد الاتصال قبل اكتمال حفظ creds.update.
      scheduleReconnect(code);
    }
  });

  sockets.set(key, sock);
  states.set(key, state.creds.registered ? "connecting" : "pairing");
  waLog(`slot ${key}: socket created; registered=${!!state.creds.registered}`);
  return { sock, state };
}

async function waitForConnected(key, sock, timeoutMs = 45000) {
  const started = Date.now();
  const generationAtStart = slotGenerations.get(key) || 0;
  while (Date.now() - started < timeoutMs) {
    // لا تسمح لطلب قديم أُلغي أن يكمل بالاعتماد على socket جديد لنفس المعرّف.
    if ((slotGenerations.get(key) || 0) !== generationAtStart) {
      throw new Error("تم إلغاء طلب واتساب للحساب.");
    }
    const current = sockets.get(key) || sock;
    const auth = authStates.get(key);
    // sock.user قد يظل موجوداً داخل socket قديم بعد إغلاق الاتصال؛ لا نعتبره متصلاً إلا بعد حدث open.
    if (states.get(key) === "connected" && current.user) return current;
    // لا تحكم بأن الحساب غير مقترن من قيمة states وحدها؛ بيانات creds هي المرجع.
    if (auth && !auth.creds.registered) {
      throw new Error("لم يكتمل اقتران هذا الحساب بعد. أدخل كود الربط من واتساب ثم حدّث الحالة.");
    }
    await new Promise(resolve => setTimeout(resolve, 400));
  }
  if ((slotGenerations.get(key) || 0) !== generationAtStart) {
    throw new Error("تم إلغاء طلب واتساب للحساب.");
  }
  const auth = authStates.get(key);
  if (auth?.creds?.registered) {
    throw new Error("تم حفظ تسجيل الجهاز، لكن اتصال واتساب لم يصل إلى connection=open بعد إعادة الاتصال. راجع رسائل [WA] في سجل السيرفر.");
  }
  throw new Error("لم يكتمل اقتران حساب واتساب بعد.");
}

function normalizeUsername(value) {
  if (typeof value === "string") return value.trim().replace(/^@/, "");
  if (!value || typeof value !== "object") return "";
  const candidate = value.username ?? value.name ?? value.userName ??
    value.user?.username ?? value.result?.username ?? value.data?.username ??
    value.list?.[0]?.username ?? "";
  return String(candidate || "").trim().replace(/^@/, "");
}

function restartSlotAfterTimeout(key) {
  const sock = sockets.get(key);
  if (!sock || intentionallyDeleted.has(key)) return;

  // احتفظ بالجلسة وبمرجع socket حتى يستقبل connection.update حدث الإغلاق.
  // جدولة إعادة الاتصال قبل الإغلاق تمنع الاعتماد على وصول حدث close وحده.
  states.set(key, "disconnected");
  const scheduleReconnect = reconnectSchedulers.get(key);
  if (scheduleReconnect) scheduleReconnect(null);
  waLog(`slot ${key}: انتهت مهلة الطلب؛ جارٍ إعادة تشغيل الاتصال مع الاحتفاظ بالجلسة`);
  try {
    sock.end(new Error("انتهت مهلة طلب واتساب؛ إعادة تهيئة الاتصال"));
  } catch (error) {
    waLog(`slot ${key}: تعذر إغلاق الاتصال المنتهي مهلته: ${errText(error)}`);
  }
}

function releaseSlot(key) {
  // هذه الدالة للحذف/الإلغاء المتعمد فقط، وليست لمعالجة timeout.
  intentionallyDeleted.add(key);
  const timer = reconnectTimers.get(key);
  if (timer) clearTimeout(timer);
  reconnectTimers.delete(key);
  reconnectSchedulers.delete(key);
  const sock = sockets.get(key);
  if (sock) {
    try { sock.end(undefined); } catch {}
    sockets.delete(key);
  }
  states.delete(key);
  authStates.delete(key);
  reconnectAttempts.delete(key);
}

async function ensureSlot(slot, timeoutMs = 45000) {
  const key = String(slot);
  let sock = sockets.get(key);
  if (!sock) {
    const dir = path.join(ROOT, key);
    if (!fs.existsSync(dir)) throw new Error("لا توجد جلسة محفوظة لهذا الحساب");
    ({ sock } = await connectSlot(key));
  }
  const auth = authStates.get(key);
  if (auth && !auth.creds.registered) {
    throw new Error("الحساب لم يكمل الاقتران بعد. أدخل كود الربط من تطبيق واتساب أولاً.");
  }
  return await waitForConnected(key, sock, timeoutMs);
}

async function handle(msg) {
  const { id, action, slot, phone, username, skipUsernameLookup } = msg;
  const key = String(slot ?? "");
  try {
    if (action === "cancel") {
      if (!validSlotKey(key)) throw new Error("رقم الحساب غير صحيح");
      releaseSlot(key);
      slotQueues.delete(key);
      return out({ id, ok: true, cancelled: true });
    }

    if (action === "add") {
      if (!validSlotKey(key)) throw new Error("رقم الحساب غير صحيح");
      if (sockets.has(key)) throw new Error("هذا الموضع مستخدم بالفعل");
      const dir = path.join(ROOT, key);
      fs.mkdirSync(dir, { recursive: true });
      let sock = null;
      let state = null;
      waLog(`slot ${key}: بدء طلب اقتران جديد`);
      try {
        const created = await connectSlot(key);
        sock = created.sock;
        state = created.state;
        if (state.creds.registered) {
          return out({ id, ok: true, code: "الجلسة مسجلة بالفعل", alreadyRegistered: true });
        }

        waLog(`slot ${key}: انتظار فتح اتصال WebSocket مع واتساب`);
        if (!(await waitForSocketOpen(sock, 40000))) {
          throw new Error("تعذر فتح اتصال WebSocket مع خوادم واتساب خلال 40 ثانية. تأكد إن السيرفر بيسمح بالاتصال بـ web.whatsapp.com ثم أعد المحاولة.");
        }
        waLog(`slot ${key}: الاتصال مفتوح، جاري طلب كود الاقتران`);
        let pairingTimer;
        let code;
        try {
          code = await Promise.race([
            sock.requestPairingCode(String(phone)),
            new Promise((_, reject) => {
              pairingTimer = setTimeout(() => {
                const wsOpen = sock?.ws?.isOpen === true;
                const detail = wsOpen
                  ? "اتصال السيرفر مفتوح، لكن واتساب لم يرسل إشارة بدء الاقتران لهذا الاتصال."
                  : "اتصال WebSocket بخوادم واتساب لم يفتح بشكل سليم.";
                reject(new Error(`انتهت مهلة تجهيز الاقتران بعد 30 ثانية. ${detail} أعد المحاولة بعد التأكد من اتصال السيرفر.`));
              }, 30000);
            })
          ]);
        } finally {
          if (pairingTimer) clearTimeout(pairingTimer);
        }

        if (state.creds.registered) {
          return out({ id, ok: true, alreadyRegistered: true, code: null });
        }
        waLog(`slot ${key}: كود الاقتران أصبح جاهزاً`);
        return out({ id, ok: true, code });
      } catch (e) {
        // لا تمسح اعتماداً تم تسجيله فعلياً؛ 515 بعد نجاح الربط يجب أن يعيد فتح الجلسة.
        if (state?.creds?.registered) {
          states.set(key, "connecting");
          return out({ id, ok: true, alreadyRegistered: true, code: null });
        }
        intentionallyDeleted.add(key);
        const timer = reconnectTimers.get(key);
        if (timer) clearTimeout(timer);
        reconnectTimers.delete(key);
        reconnectSchedulers.delete(key);
        reconnectAttempts.delete(key);
        if (sock) {
          try { sock.end(new Error("تم إلغاء طلب الاقتران بعد انتهاء المهلة")); } catch {}
        }
        if (sockets.get(key) === sock) sockets.delete(key);
        states.delete(key);
        authStates.delete(key);
        fs.rmSync(dir, { recursive: true, force: true });
        waLog(`slot ${key}: انتهى طلب الاقتران وتم تنظيف الجلسة المؤقتة: ${errText(e)}`);
        throw e;
      }
    }

    if (action === "status") {
      if (!validSlotKey(key)) throw new Error("رقم الحساب غير صحيح");
      const dir = path.join(ROOT, key);
      if (!fs.existsSync(dir)) return out({ id, ok: true, connected: false, registered: false });
      let sock = sockets.get(key);
      if (!sock) ({ sock } = await connectSlot(key));
      const auth = authStates.get(key);
      if (!auth?.creds?.registered) {
        // أبقِ socket قائماً حتى يلتقط حدث إكمال الاقتران بدلاً من إغلاقه مبكراً.
        return out({ id, ok: true, connected: false, registered: false, pairing: true });
      }
      try {
        sock = await waitForConnected(key, sock, 30000);
        let username = "";
        let usernameLookupOk = false;
        // أثناء تهيئة الفحص نحتاج فقط حالة الاتصال؛ لا نطلب GraphQL لقراءة
        // اليوزر لأن هذا الطلب قد يرجع Not Found ولا علاقة له بسلامة الاتصال.
        if (!skipUsernameLookup) {
          try {
            if (typeof sock.getMyUsername === "function") {
              // toxic-baileys returns a string when the account has a username,
              // and null when it does not. Empty string is therefore a valid result.
              username = normalizeUsername(await slotOperation(
                key, sock.getMyUsername(), 25000, "انتهت مهلة قراءة يوزر واتساب.", false
              ));
              usernameLookupOk = true;
            }
          } catch (e) {
            const lookupError = errText(e);
            // بعض إصدارات واتساب تعيد Not Found بعد حذف اليوزر بدلاً من null.
            // هذه النتيجة تعني أن الحساب لا يملك يوزراً حالياً.
            if (/not found/i.test(lookupError)) {
              username = "";
              usernameLookupOk = true;
            } else {
              process.stderr.write(`Username lookup for slot ${key} failed: ${lookupError}\n`);
            }
            if (sockets.get(key) !== sock || states.get(key) !== "connected") {
              return out({ id, ok: true, connected: false, registered: true,
                connecting: true, usernameLookupOk: false, error: lookupError });
            }
          }
        }
        return out({ id, ok: true, connected: true, registered: true,
          me: sock.user?.id || null, username, usernameLookupOk });
      } catch (e) {
        // registered=true يعني الاقتران تم؛ لا نرجع رسالة توحي بأنه لم يتم.
        return out({ id, ok: true, connected: false, registered: true, connecting: true, error: errText(e) });
      }
    }

    if (action === "get_my_username") {
      if (!validSlotKey(key)) throw new Error("رقم الحساب غير صحيح");
      // عرض القائمة لا ينتظر طويلاً إذا كان الحساب غير متصل؛ زر تحديث الحالة يوفر انتظاراً أطول.
      const sock = await ensureSlot(key, 15000);
      if (typeof sock.getMyUsername !== "function") {
        throw new Error("نسخة مكتبة واتساب الحالية لا توفر قراءة اليوزر.");
      }
      const current = await slotOperation(
        key, sock.getMyUsername(), 20000, "انتهت مهلة قراءة اليوزر من واتساب."
      );
      const username = normalizeUsername(current);
      waLog(`slot ${key}: username lookup completed; ${username ? "username found" : "WhatsApp returned no username"}`);
      // لا تغلق socket بعد قراءة اليوزر؛ يجب أن تظل جلسة الحساب متصلة.
      return out({ id, ok: true, username });
    }

    if (action === "check_username") {
      if (!validSlotKey(key)) throw new Error("رقم الحساب غير صحيح");
      const sock = await ensureSlot(key);
      if (!sock.user) throw new Error("الحساب غير متصل بعد. أكمل الاقتران أولاً.");
      if (typeof sock.checkUsername !== "function") {
        throw new Error("نسخة مكتبة واتساب الحالية لا توفر فحص اليوزر.");
      }
      const check = await slotOperation(
        key, sock.checkUsername(String(username)), 30000, "انتهت مهلة فحص اليوزر من واتساب."
      );
      return out({ id, ok: true, available: !!check?.available });
    }

    if (action === "set_username") {
      if (!validSlotKey(key)) throw new Error("رقم الحساب غير صحيح");
      const sock = await ensureSlot(key);
      if (!sock.user) throw new Error("الحساب غير متصل بعد. أكمل الاقتران ثم حدّث الحالة.");
      if (typeof sock.checkUsername !== "function" ||
          typeof sock.setUsername !== "function" ||
          typeof sock.getMyUsername !== "function") {
        throw new Error("نسخة مكتبة واتساب الحالية لا توفر واجهة تعيين اليوزر كاملة.");
      }
      const check = await slotOperation(
        key, sock.checkUsername(String(username)), 30000, "انتهت مهلة التحقق من اليوزر قبل التعيين."
      );
      if (!check?.available) {
        const suggestions = Array.isArray(check?.suggestions) && check.suggestions.length
          ? " الاقتراحات: " + check.suggestions.join(", ") : "";
        throw new Error("اليوزر غير متاح أو رفض واتساب تعيينه." + suggestions);
      }
      await slotOperation(
        key, sock.setUsername(String(username)), 30000, "انتهت مهلة تعيين اليوزر في واتساب."
      );
      const current = await slotOperation(
        key, sock.getMyUsername(), 20000, "انتهت مهلة التأكد من حفظ اليوزر."
      );
      const currentName = typeof current === "string"
        ? current
        : (current?.username || current?.name || "");
      if (String(currentName).replace(/^@/, "").toLowerCase() !== String(username).toLowerCase()) {
        throw new Error("تم إرسال طلب التعيين، لكن لم يمكن قراءة اليوزر للتأكد من حفظه. لم يتم تأكيد النجاح.");
      }
      return out({ id, ok: true, username: String(currentName).replace(/^@/, "") });
    }

    if (action === "delete") {
      if (!validSlotKey(key)) throw new Error("رقم الحساب غير صحيح");
      intentionallyDeleted.add(key);
      const timer = reconnectTimers.get(key);
      if (timer) clearTimeout(timer);
      reconnectTimers.delete(key);
      const sock = sockets.get(key);
      let remotelyLoggedOut = false;
      // لا تفتح اتصالاً جديداً أثناء الحذف؛ سجّل الخروج عن بُعد فقط إن كان socket متصلاً بالفعل.
      if (sock && states.get(key) === "connected") {
        try {
          if (typeof sock.logout === "function") {
            await withTimeout(
              sock.logout(), 1800, "انتهت مهلة تسجيل الخروج البعيد؛ سيتم تنظيف الجلسة محلياً."
            );
            remotelyLoggedOut = true;
          }
        } catch (e) {
          process.stderr.write(`Logout slot ${key} failed: ${errText(e)}\n`);
        }
      }
      releaseSlot(key);
      slotQueues.delete(key);
      const dir = path.join(ROOT, key);
      fs.rmSync(dir, { recursive: true, force: true });
      fs.writeFileSync(path.join(ROOT, `.deleted_${key}`), String(Date.now()));
      return out({ id, ok: true, remotelyLoggedOut });
    }

    throw new Error("أمر غير معروف");
  } catch (e) {
    out({ id, ok: false, error: errText(e) });
  }
}

// الجلسات محفوظة منفصلة، وتُفتح عند الحاجة فقط لتجنب تشغيل مئات الاتصالات في نفس الوقت.

const rl = readline.createInterface({ input: process.stdin, crlfDelay: Infinity });
for await (const line of rl) {
  if (!line.trim()) continue;
  let msg;
  try { msg = JSON.parse(line); } catch { continue; }
  const queueKey = String(msg.slot ?? `request-${msg.id ?? Date.now()}`);
  if (msg.action === "delete" || msg.action === "cancel") {
    slotGenerations.set(queueKey, (slotGenerations.get(queueKey) || 0) + 1);
    slotQueues.delete(queueKey);
    if (msg.action === "delete") deletingSlots.add(queueKey);
    Promise.resolve().then(() => handle(msg)).catch(error => {
      out({ id: msg.id, ok: false, error: errText(error) });
    }).finally(() => {
      if (msg.action === "delete") deletingSlots.delete(queueKey);
    });
    continue;
  }
  if (deletingSlots.has(queueKey)) {
    out({ id: msg.id, ok: false, error: "جارٍ حذف الحساب؛ أعد المحاولة بعد انتهاء الحذف." });
    continue;
  }
  const generation = slotGenerations.get(queueKey) || 0;
  const previous = slotQueues.get(queueKey) || Promise.resolve();
  const task = previous.catch(() => {}).then(() => {
    if ((slotGenerations.get(queueKey) || 0) !== generation || deletingSlots.has(queueKey)) {
      return out({ id: msg.id, ok: false, error: "تم إلغاء طلب واتساب قبل تنفيذه." });
    }
    return handle(msg);
  });
  slotQueues.set(queueKey, task);
  task.finally(() => {
    if (slotQueues.get(queueKey) === task) slotQueues.delete(queueKey);
  }).catch(() => {});
}
'''


def ensure_runtime() -> None:
    """إنشاء جسر Node وتثبيت المكتبة المطلوبة تلقائياً عند أول تشغيل."""
    node = shutil.which("node")
    npm = shutil.which("npm")
    if not node or not npm:
        raise RuntimeError(
            "Node.js وnpm غير موجودين. ثبّت Node.js إصدار 20 أو أحدث ثم أعد التشغيل."
        )
    version_text = subprocess.check_output([node, "--version"], text=True).strip()
    match = re.search(r"v?(\d+)", version_text)
    if not match or int(match.group(1)) < 20:
        raise RuntimeError(f"إصدار Node.js الحالي هو {version_text}; المطلوب 20 أو أحدث.")

    RUNTIME_DIR.mkdir(parents=True, exist_ok=True)
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    if not BRIDGE_FILE.exists() or BRIDGE_FILE.read_text(encoding="utf-8") != BRIDGE_SOURCE:
        BRIDGE_FILE.write_text(BRIDGE_SOURCE, encoding="utf-8")
    package_data = {
        "name": "whatsapp-accounts-bot-runtime",
        "version": "1.0.0",
        "private": True,
        "type": "module",
        # نستخدم الحزمة المنشورة على npm بدل نسخة GitHub: تثبيت أسرع بكتير
        # وبيشتغل من غير git ولا خطوة build، وده اللي كان بيخلي الربط يفضل معلّق.
        "dependencies": {"toxic-baileys": BRIDGE_PKG_VERSION},
    }
    PACKAGE_FILE.write_text(json.dumps(package_data, indent=2), encoding="utf-8")
    module_entry = RUNTIME_DIR / "node_modules" / "toxic-baileys"
    installed_version = None
    try:
        installed_meta = json.loads((module_entry / "package.json").read_text(encoding="utf-8"))
        installed_version = installed_meta.get("version")
    except (OSError, json.JSONDecodeError):
        pass
    if installed_version != BRIDGE_PKG_VERSION:
        install = subprocess.run(
            [npm, "install", "--prefix", str(RUNTIME_DIR), "--omit=dev", "--no-audit", "--no-fund", "--loglevel=error"],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.PIPE,
            text=True,
            timeout=300,
        )
        if install.returncode:
            raise RuntimeError((install.stderr or "npm install failed").strip()[-2500:])


def accounts_file_for_user(owner_id=None) -> Path:
    """Return an isolated account file for one Telegram user.

    The old accounts.json remains assigned to the developer so existing
    accounts and their WhatsApp sessions continue to work unchanged.
    """
    owner = str(owner_id or DEVELOPER_ID)
    if owner == str(DEVELOPER_ID):
        return ACCOUNTS_FILE
    if not owner.isdigit():
        raise ValueError("معرّف مستخدم تيليجرام غير صالح")
    return ACCOUNTS_BY_USER_DIR / f"{owner}.json"


def load_accounts(owner_id=None) -> dict:
    path = accounts_file_for_user(owner_id)
    path.parent.mkdir(parents=True, exist_ok=True)
    if not path.exists():
        return {}
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
        return data if isinstance(data, dict) else {}
    except Exception:
        log.exception("تعذرت قراءة ملف حسابات المستخدم %s", owner_id or DEVELOPER_ID)
        return {}


def save_accounts(data: dict, owner_id=None) -> None:
    path = accounts_file_for_user(owner_id)
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(".tmp")
    tmp.write_text(json.dumps(data, ensure_ascii=False, indent=2), encoding="utf-8")
    tmp.replace(path)


def whatsapp_session_slot(owner_id, slot: str, item: Optional[dict] = None) -> str:
    """Return the immutable WhatsApp-session key, not the visible account number."""
    owner_id = owner_id or DEVELOPER_ID
    saved = (item or {}).get("bridge_slot")
    if saved:
        return str(saved)
    if str(owner_id) == str(DEVELOPER_ID):
        # Existing developer accounts without bridge_slot keep their legacy numeric key.
        return str(slot)
    return f"{int(owner_id)}_{slot}"


def allocate_bridge_slot(owner_id, accounts: dict) -> str:
    """Allocate a never-reused session key so visible account renumbering is safe."""
    owner = str(int(owner_id or DEVELOPER_ID))
    prefix = owner + "_"
    used = {
        str(item.get("bridge_slot"))
        for item in accounts.values()
        if isinstance(item, dict) and item.get("bridge_slot")
    }
    sessions_dir = DATA_DIR / "whatsapp_sessions"
    for suffix in range(1, MAX_ACCOUNTS + 1):
        candidate = f"{prefix}{suffix}"
        if (
            candidate not in used
            and not (sessions_dir / candidate).exists()
            and not (sessions_dir / f".deleted_{candidate}").exists()
        ):
            return candidate
    raise RuntimeError("تعذر تخصيص معرّف جلسة جديد؛ وصل عدد جلسات واتساب إلى الحد الأقصى.")


def compact_account_slots(accounts: dict, owner_id: int):
    """Compact visible account numbers while preserving each WhatsApp bridge_slot."""
    compacted = {}
    mapping = {}
    ordered = sorted(accounts.items(), key=lambda pair: int(pair[0]))
    for new_number, (old_slot, raw_item) in enumerate(ordered, start=1):
        item = dict(raw_item) if isinstance(raw_item, dict) else {}
        if not item.get("bridge_slot"):
            item["bridge_slot"] = whatsapp_session_slot(owner_id, str(old_slot), item)
        new_slot = str(new_number)
        mapping[str(old_slot)] = new_slot
        compacted[new_slot] = item
    return compacted, mapping


def remap_active_scan_slots(context, owner_id: int, mapping: dict) -> None:
    """Keep the live scan's visible account references aligned after account deletion."""
    queues = context.application.bot_data.setdefault("manual_queues", {})
    qdata = queues.get(owner_id)
    if not qdata:
        return
    for key in ("slots", "selected_slots", "active_slots"):
        values = qdata.get(key)
        if isinstance(values, list):
            qdata[key] = list(dict.fromkeys(
                mapping[str(value)] for value in values if str(value) in mapping
            ))
    current_slots = qdata.get("current_slots") or []
    current_names = qdata.get("current_usernames") or []
    if current_slots:
        pairs = [
            (mapping[str(old)], name)
            for old, name in zip(current_slots, current_names)
            if str(old) in mapping
        ]
        qdata["current_slots"] = [slot for slot, _ in pairs]
        qdata["current_usernames"] = [name for _, name in pairs]
    single = qdata.get("slot")
    if single is not None:
        qdata["slot"] = mapping.get(str(single))
    pending_selection = context.user_data.get("queue_add_selected_slots")
    if isinstance(pending_selection, list):
        context.user_data["queue_add_selected_slots"] = list(dict.fromkeys(
            mapping[str(value)] for value in pending_selection if str(value) in mapping
        ))


def load_bot_state() -> dict:
    """Load persistent public-access, contact, user and subscription settings."""
    defaults = {
        "free_disabled": False,
        "contact_enabled": False,
        "users": {},
        "subscriptions": {},
        "start_rate_limits": {},
    }
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    if not BOT_STATE_FILE.exists():
        return defaults
    try:
        raw = json.loads(BOT_STATE_FILE.read_text(encoding="utf-8"))
        if not isinstance(raw, dict):
            return defaults
        state = {**defaults, **raw}
        if not isinstance(state.get("users"), dict):
            state["users"] = {}
        if not isinstance(state.get("subscriptions"), dict):
            state["subscriptions"] = {}
        if not isinstance(state.get("start_rate_limits"), dict):
            state["start_rate_limits"] = {}
        return state
    except Exception:
        log.exception("تعذرت قراءة bot_state.json؛ سيتم استخدام الإعدادات الافتراضية")
        return defaults


def save_bot_state(state: dict) -> None:
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    tmp = BOT_STATE_FILE.with_suffix(".tmp")
    tmp.write_text(json.dumps(state, ensure_ascii=False, indent=2), encoding="utf-8")
    tmp.replace(BOT_STATE_FILE)


def cairo_now() -> datetime:
    return datetime.now(timezone.utc).astimezone(CAIRO_TZ)


def format_cairo_datetime(value) -> str:
    if isinstance(value, (int, float)):
        dt = datetime.fromtimestamp(value, timezone.utc).astimezone(CAIRO_TZ)
    else:
        dt = value.astimezone(CAIRO_TZ)
    # اعرض الساعة بدون صفر في البداية، مثل 3:25 بدلاً من 03:25.
    return f"{dt:%Y-%m-%d} {dt.strftime('%I:%M %p').lstrip('0')}"


def format_cairo_time(value=None) -> str:
    dt = value or cairo_now()
    return dt.strftime("%I:%M %p").lstrip("0")


def _subscription_expiry(entry) -> float:
    try:
        if isinstance(entry, dict):
            return float(entry.get("expires_at", 0))
        return float(entry or 0)
    except (TypeError, ValueError):
        return 0.0


def find_user_id_by_username(username: str, state: dict) -> Optional[str]:
    wanted = str(username or "").strip().lstrip("@").lower()
    for user_id, info in state.get("users", {}).items():
        if str((info or {}).get("username") or "").strip().lstrip("@").lower() == wanted:
            return str(user_id)
    return None


def resolve_subscription_target(raw: str, state: dict):
    """Return (storage key, known user id), accepting a numeric ID or @username."""
    value = str(raw or "").strip()
    if value.isdigit() and 1 <= int(value) <= (2**52 - 1):
        user_id = str(int(value))
        return user_id, user_id
    username = value.lstrip("@").strip()
    if re.fullmatch(r"[A-Za-z][A-Za-z0-9_]{4,31}", username):
        user_id = find_user_id_by_username(username, state)
        if user_id:
            return user_id, user_id
        return "username:" + username.lower(), None
    raise ValueError("أرسل آيدي رقمي صحيح أو يوزر تيليجرام صحيح يبدأ بـ @.")


def member_display_name(target_key: str, user_id: Optional[str], state: dict) -> str:
    if user_id:
        info = state.get("users", {}).get(str(user_id), {}) or {}
        full_name = " ".join(x for x in (info.get("first_name"), info.get("last_name")) if x).strip()
        username = str(info.get("username") or "").strip().lstrip("@")
        if full_name and username:
            return f"{full_name} (@{username})"
        if full_name:
            return full_name
        if username:
            return "@" + username
        return "ID " + str(user_id)
    if str(target_key).startswith("username:"):
        return "@" + str(target_key).split(":", 1)[1]
    return "ID " + str(target_key)


def get_user_subscription(user, state: Optional[dict] = None):
    state = state or load_bot_state()
    subscriptions = state.get("subscriptions", {})
    user_id = str(getattr(user, "id", "") or "")
    username = str(getattr(user, "username", "") or "").strip().lstrip("@").lower()
    keys = [user_id] if user_id else []
    if username:
        keys.append("username:" + username)
    now_ts = datetime.now(timezone.utc).timestamp()
    for key in keys:
        entry = subscriptions.get(key)
        expiry = _subscription_expiry(entry)
        if entry and expiry > now_ts:
            return key, entry, expiry
    return None, None, None


def user_is_allowed(user, state: Optional[dict] = None) -> bool:
    if not user:
        return False
    if int(getattr(user, "id", 0) or 0) == DEVELOPER_ID:
        return True
    state = state or load_bot_state()
    if not state.get("free_disabled", False):
        return True
    _key, entry, expiry = get_user_subscription(user, state)
    if not entry:
        return False
    expiry = _subscription_expiry(entry)
    return bool(expiry and expiry > datetime.now(timezone.utc).timestamp())


def user_id_is_allowed(user_id: int) -> bool:
    """Check current subscription for a running background scan."""
    state = load_bot_state()
    if not state.get("free_disabled", False):
        return True
    entry = state.get("subscriptions", {}).get(str(user_id))
    expiry = _subscription_expiry(entry)
    return bool(entry and expiry > datetime.now(timezone.utc).timestamp())


def subscription_required(func):
    """Protect user-facing account and scan actions while subscription mode is active."""
    async def guarded(update: Update, context: ContextTypes.DEFAULT_TYPE, *args, **kwargs):
        if is_dev(update) or user_is_allowed(update.effective_user):
            return await func(update, context, *args, **kwargs)
        query = update.callback_query
        if query:
            await query.answer("اشتراكك غير فعال. تواصل مع المطور لتفعيل الاشتراك.", show_alert=True)
            if query.message:
                await send_free_disabled(query.message, context)
        elif update.effective_message:
            await send_free_disabled(update.effective_message, context)
        return
    guarded.__name__ = func.__name__
    guarded.__doc__ = func.__doc__
    return guarded


def register_started_user(user):
    """Remember a first /start and migrate username-based subscriptions to their ID."""
    state = load_bot_state()
    if not user or int(user.id) == DEVELOPER_ID:
        return state, False
    users = state.setdefault("users", {})
    user_id = str(user.id)
    old = users.get(user_id)
    is_new = old is None
    info = {
        "first_name": str(user.first_name or ""),
        "last_name": str(user.last_name or ""),
        "username": str(user.username or ""),
        "joined_at": (old or {}).get("joined_at") or cairo_now().isoformat(),
        # Keep the join alert pending until Telegram confirms delivery to the developer.
        "join_notice_pending": bool((old or {}).get("join_notice_pending", is_new)),
    }
    changed = info != old
    users[user_id] = info
    username = str(user.username or "").strip().lstrip("@").lower()
    if username:
        username_key = "username:" + username
        subscriptions = state.setdefault("subscriptions", {})
        if username_key in subscriptions:
            subscriptions.setdefault(user_id, subscriptions[username_key])
            subscriptions.pop(username_key, None)
            changed = True
    if changed:
        save_bot_state(state)
    return state, is_new


def styled_button(text: str, **kwargs):
    """Create a blue inline button, or a green button for back navigation."""
    if "api_kwargs" not in kwargs:
        label = str(text)
        is_back = any(marker in label for marker in ("رجوع", "الرجوع", "السابق")) or label.strip().startswith("⬅️")
        kwargs["api_kwargs"] = {"style": "success" if is_back else "primary"}
    return InlineKeyboardButton(text, **kwargs)


def developer_button():
    # api_kwargs keeps compatibility with the project's python-telegram-bot 21.6.
    return styled_button(
        "المطور", url=f"tg://user?id={DEVELOPER_ID}",
        api_kwargs={"style": "primary"},
    )


def admin_cancel_keyboard():
    # أزرار الإلغاء القديمة تُستخدم فقط في رسائل الواجهة القديمة المعتمدة على Inline.
    return InlineKeyboardMarkup([[styled_button("❌ إلغاء", callback_data="admin_cancel")]])


def developer_cancel_reply_keyboard():
    """Reply keyboard used inside developer text-input flows."""
    rows = [
        [KeyboardButton("🔒 تفعيل نظام الاشتراك"), KeyboardButton("🟢 تعطيل نظام الاشتراك")],
        [KeyboardButton("➕ تفعيل اشتراك عضو"), KeyboardButton("➖ تعطيل اشتراك عضو")],
        [KeyboardButton("📊 حالة البوت")],
        [KeyboardButton("📨 تفعيل التواصل"), KeyboardButton("🔕 تعطيل التواصل")],
        [KeyboardButton("🔄 تحديث البوت")],
        [KeyboardButton("❌ إلغاء العملية")],
    ]
    return ReplyKeyboardMarkup(rows, resize_keyboard=True, is_persistent=True)


FREE_DISABLED_TEXT = "<b>🛑 الوضع المجاني معطل..!\n💎 للتفعيل تواصل مع المطور.</b>"


async def send_free_disabled(message, context):
    await message.reply_text(
        FREE_DISABLED_TEXT,
        parse_mode="HTML",
        reply_markup=InlineKeyboardMarkup([[developer_button()]]),
    )


async def forward_user_message(message, context):
    """Forward the original incoming Telegram message to the developer."""
    sender = message.from_user
    if sender:
        full_name = " ".join(x for x in (sender.first_name, sender.last_name) if x).strip() or "بدون اسم"
        username = "@" + sender.username if sender.username else "بدون يوزر"
        header = (
            "<b>📩 رسالة جديدة من مستخدم</b>\n"
            f"👤 الاسم: {html.escape(full_name)}\n"
            f"▣ اليوزر: {html.escape(username)}\n"
            f"▣ الايدي: <code>{sender.id}</code>"
        )
        await context.bot.send_message(chat_id=DEVELOPER_ID, text=header, parse_mode="HTML")
    await context.bot.forward_message(
        chat_id=DEVELOPER_ID,
        from_chat_id=message.chat_id,
        message_id=message.message_id,
    )
    try:
        await message.reply_text("✅ تم تحويل رسالتك إلى المطور.")
    except Exception:
        pass


_PENDING_SUBSCRIPTION_NOTICE_LOCK = asyncio.Lock()


async def send_pending_subscription_notice(user, context, state=None):
    """Send a deferred activation notice at most once after the user opens the bot."""
    user_id = str(user.id)
    async with _PENDING_SUBSCRIPTION_NOTICE_LOCK:
        # اقرأ أحدث نسخة داخل القفل حتى لا ترسل طلبات /start المتزامنة الإشعار مرتين.
        latest = load_bot_state()
        subscriptions = latest.setdefault("subscriptions", {})
        entry = subscriptions.get(user_id)
        username = str(getattr(user, "username", "") or "").strip().lstrip("@").lower()
        username_key = "username:" + username if username else None
        if not entry and username_key and username_key in subscriptions:
            entry = subscriptions.pop(username_key)
            subscriptions[user_id] = entry
            save_bot_state(latest)
        if not isinstance(entry, dict) or not entry.get("notice_pending"):
            return

        expiry = _subscription_expiry(entry)
        if expiry <= datetime.now(timezone.utc).timestamp():
            entry["notice_pending"] = False
            entry["notice_expired"] = True
            save_bot_state(latest)
            return

        now = cairo_now()
        text = (
            "<b>✅ تم تفعيل اشتراك لك</b>\n"
            f"<b>⏰ الوقت الآن: {format_cairo_datetime(now)}</b>\n"
            f"<b>📅 انتهاء الاشتراك: {format_cairo_datetime(expiry)}</b>"
        )

        # سجّل استهلاك الإشعار قبل الإرسال لتفادي تكراره مع ضغط /start عدة مرات.
        entry["notice_pending"] = False
        entry["notice_sent_at"] = datetime.now(timezone.utc).timestamp()
        save_bot_state(latest)
        try:
            await context.bot.send_message(chat_id=user.id, text=text, parse_mode="HTML")
        except Exception as exc:
            # لو فشل الإرسال، أعده إلى قائمة الانتظار لمحاولة واحدة لاحقة.
            retry_state = load_bot_state()
            retry_entry = retry_state.get("subscriptions", {}).get(user_id)
            if isinstance(retry_entry, dict):
                retry_entry["notice_pending"] = True
                retry_entry.pop("notice_sent_at", None)
                save_bot_state(retry_state)
            log.info("سيتم إعادة محاولة إرسال إشعار الاشتراك عند فتح المستخدم للبوت: %s", exc)


def is_dev(update: Update) -> bool:
    return bool(update.effective_user and update.effective_user.id == DEVELOPER_ID and DEVELOPER_ID)


async def deny(update: Update) -> None:
    if update.callback_query:
        await update.callback_query.answer("هذا البوت خاص بالمطور فقط.", show_alert=True)
    elif update.effective_message:
        await update.effective_message.reply_text("⛔ هذا البوت خاص بالمطور فقط.")


_RUNTIME_INIT_LOCK = asyncio.Lock()
_ACTIVE_ACCOUNT_REFRESH_USERS = set()


class WhatsAppBridge:
    def __init__(self):
        self.proc: Optional[asyncio.subprocess.Process] = None
        self.reader_task = None
        self.stderr_task = None
        self.pending = {}
        self.send_lock = asyncio.Lock()
        self.start_lock = asyncio.Lock()

    async def start(self):
        # يمنع تشغيل أكثر من جسر عند وصول طلبين في نفس اللحظة.
        async with self.start_lock:
            if self.proc and self.proc.returncode is None:
                return
            # التثبيت وفحص Node عمليات متزامنة؛ ننقلها لخيط منفصل حتى لا تجمد حلقة البوت.
            async with _RUNTIME_INIT_LOCK:
                await asyncio.to_thread(ensure_runtime)
            self.proc = await asyncio.create_subprocess_exec(
            "node", str(BRIDGE_FILE),
            cwd=str(BASE_DIR),
            stdin=asyncio.subprocess.PIPE,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )
        self.reader_task = asyncio.create_task(self._read_stdout())
        self.stderr_task = asyncio.create_task(self._read_stderr())

    async def _read_stdout(self):
        proc = self.proc
        while proc and proc.stdout:
            line = await proc.stdout.readline()
            if not line:
                break
            try:
                msg = json.loads(line.decode("utf-8", "replace"))
            except Exception:
                log.warning("مخرجات غير مفهومة من جسر واتساب: %r", line[:300])
                continue
            req_id = msg.get("id")
            fut = self.pending.pop(req_id, None) if req_id else None
            if fut and not fut.done():
                fut.set_result(msg)
        # لا نترك الطلبات معلقة إذا توقف جسر Node.
        for req_id, fut in list(self.pending.items()):
            if not fut.done():
                fut.set_exception(RuntimeError("توقف اتصال جسر واتساب."))
            self.pending.pop(req_id, None)

    async def _read_stderr(self):
        proc = self.proc
        while proc and proc.stderr:
            line = await proc.stderr.readline()
            if line:
                message = line.decode("utf-8", "replace").rstrip()
                if message.startswith("[WA]"):
                    print(message, flush=True)
                elif any(word in message.lower() for word in ("error", "failed", "exception", "fatal")):
                    log.error("WhatsApp bridge: %s", message)

    async def request(self, action: str, **kwargs):
        await self.start()
        if not self.proc or not self.proc.stdin or self.proc.returncode is not None:
            raise RuntimeError("جسر واتساب غير شغال.")
        req_id = os.urandom(8).hex()
        fut = asyncio.get_running_loop().create_future()
        self.pending[req_id] = fut
        payload = {"id": req_id, "action": action, **kwargs}
        timeouts = {
            "add": 75,
            # The per-account bridge queue may contain an active scan/set operation.
            # Allow that bounded operation plus the status connection/username lookup to finish.
            "status": 190,
            "get_my_username": 45,
            "check_username": 85,
            "set_username": 140,
            "delete": 8,
            "cancel": 8,
        }
        request_timeout = timeouts.get(action, 60)
        try:
            async with self.send_lock:
                self.proc.stdin.write((json.dumps(payload, ensure_ascii=False) + "\n").encode())
                await self.proc.stdin.drain()
            result = await asyncio.wait_for(fut, timeout=request_timeout)
        except asyncio.TimeoutError as exc:
            slot = kwargs.get("slot")
            cancel_sent = False
            # A status refresh is read-only; its timeout must never trigger the destructive slot cancel.
            if slot and action not in ("delete", "cancel", "status"):
                try:
                    await asyncio.wait_for(self._send_cancel(str(slot)), timeout=2)
                    cancel_sent = True
                except Exception as cancel_exc:
                    log.warning("تعذر إرسال إلغاء للطلب المتأخر على الحساب %s: %s", slot, cancel_exc)
            detail = (
                "تم إرسال أمر إلغاء للعملية المتأخرة حتى لا تعطل الطلب التالي."
                if cancel_sent else
                "لم يصل تأكيد من الجسر؛ لم يتم اعتبار العملية ناجحة."
            )
            raise RuntimeError(
                f"جسر واتساب لم يرسل نتيجة خلال {request_timeout} ثانية. {detail}"
            ) from exc
        finally:
            # Also runs when a scan task is cancelled, preventing stale pending entries.
            if self.pending.get(req_id) is fut:
                self.pending.pop(req_id, None)
        if not result.get("ok"):
            raise RuntimeError(result.get("error", "حدث خطأ غير معروف في واتساب"))
        return result

    async def _send_cancel(self, slot: str):
        """Send a non-waiting cancel frame; Node handles it outside the slot queue."""
        proc = self.proc
        if not proc or not proc.stdin or proc.returncode is not None:
            return
        payload = {"id": os.urandom(8).hex(), "action": "cancel", "slot": str(slot)}
        async with self.send_lock:
            if proc is self.proc and proc.returncode is None and proc.stdin:
                proc.stdin.write((json.dumps(payload, ensure_ascii=False) + "\n").encode())
                await proc.stdin.drain()

    async def cancel_slots(self, slots):
        """Abort in-flight WhatsApp work for these slots without deleting credentials."""
        if not self.proc or self.proc.returncode is not None or not self.proc.stdin:
            return
        await asyncio.gather(
            *(self.request("cancel", slot=str(slot)) for slot in dict.fromkeys(slots)),
            return_exceptions=True,
        )

    async def close(self):
        proc, self.proc = self.proc, None
        tasks = [self.reader_task, self.stderr_task]
        self.reader_task = None
        self.stderr_task = None
        if proc and proc.returncode is None:
            try:
                proc.kill()
            except ProcessLookupError:
                pass
            try:
                await asyncio.wait_for(proc.wait(), timeout=2)
            except asyncio.TimeoutError:
                try:
                    proc.kill()
                except ProcessLookupError:
                    pass
                try:
                    await asyncio.wait_for(proc.wait(), timeout=1)
                except asyncio.TimeoutError:
                    log.error("تعذر تأكيد توقف جسر واتساب بعد الإغلاق الإجباري.")
        for future in list(self.pending.values()):
            if not future.done():
                future.cancel()
        self.pending.clear()
        for task in tasks:
            if task and not task.done():
                task.cancel()
        if tasks:
            await asyncio.gather(*(task for task in tasks if task), return_exceptions=True)


class WhatsAppBridgeManager:
    """Keep WhatsApp Node processes isolated by Telegram account owner."""
    def __init__(self):
        self._bridges = {}

    def for_user(self, owner_id):
        key = str(owner_id or DEVELOPER_ID)
        bridge = self._bridges.get(key)
        if bridge is None:
            bridge = WhatsAppBridge()
            self._bridges[key] = bridge
        return bridge

    async def close_all(self):
        bridges = list(self._bridges.values())
        if bridges:
            await asyncio.gather(*(item.close() for item in bridges), return_exceptions=True)
        self._bridges.clear()


bridge_manager = WhatsAppBridgeManager()


HOME_TEXT = (
    "<b>┓▣ اهلا بك عزيزي.\n"
    "│▣ اليك تحكم يوزرات الواتساب.\n"
    "┛▣ قناه المطور : @market_motamared</b>"
)


def home_keyboard():
    """واجهة المستخدمين فقط؛ لا تحتوي أي أوامر خاصة بالمطور."""
    return InlineKeyboardMarkup([
        [styled_button("📱 عرض الحسابات", callback_data="accounts")],
        [
            styled_button("➕ إضافة حساب", callback_data="add_account"),
            styled_button("🗑 حذف حساب", callback_data="delete_start"),
        ],
        [styled_button("▶️ تفعيل الفحص من ملف TXT", callback_data="bulk_start")],
    ])



DEV_MENU = {
    # تبقى الأوامر النصية متاحة عند كتابتها يدوياً، لكنها غير ظاهرة كأزرار في كيب المطور.
    "📱 عرض الحسابات": "accounts",
    "➕ إضافة حساب": "add",
    "🗑 حذف حساب": "delete",
    "🔎 فحص يوزرات TXT": "bulk",
    "🔒 تفعيل نظام الاشتراك": "free_on",
    "🟢 تعطيل نظام الاشتراك": "free_off",
    "➕ تفعيل اشتراك عضو": "sub_add",
    "➖ تعطيل اشتراك عضو": "sub_remove",
    "📊 حالة البوت": "status",
    "📨 تفعيل التواصل": "contact_on",
    "🔕 تعطيل التواصل": "contact_off",
    "🔄 تحديث البوت": "restart",
}

def developer_reply_keyboard():
    rows = [
        [KeyboardButton("🔒 تفعيل نظام الاشتراك"), KeyboardButton("🟢 تعطيل نظام الاشتراك")],
        [KeyboardButton("➕ تفعيل اشتراك عضو"), KeyboardButton("➖ تعطيل اشتراك عضو")],
        [KeyboardButton("📊 حالة البوت")],
        [KeyboardButton("📨 تفعيل التواصل"), KeyboardButton("🔕 تعطيل التواصل")],
        [KeyboardButton("🔄 تحديث البوت")],
    ]
    return ReplyKeyboardMarkup(rows, resize_keyboard=True, is_persistent=True)


def account_keyboard(slot: str):
    return InlineKeyboardMarkup([
        [styled_button("➕ إضافة يوزر للحساب", callback_data=f"username:{slot}")],
        [styled_button("🔄 تحديث الاقتران والبيانات", callback_data=f"refresh:{slot}")],
        [styled_button("🗑 حذف الحساب", callback_data=f"delete:{slot}")],
        [styled_button("⬅️ الحسابات", callback_data="accounts")],
    ])


def mask_phone(phone: str) -> str:
    # Keep the complete number in plain-text contexts.
    return str(phone or "")


def phone_spoiler_html(phone: str) -> str:
    """Show the first four and final two digits; conceal all digits between them."""
    phone = str(phone or "")
    if len(phone) <= 6:
        return html.escape(phone)
    return (
        html.escape(phone[:4]) + "<tg-spoiler>" +
        html.escape(phone[4:-2]) + "</tg-spoiler>" +
        html.escape(phone[-2:])
    )


def account_username(item: dict) -> str:
    # بعد تحديث ناجح، قيمة username هي المصدر الحاسم حتى لو كانت فارغة؛
    # لا نرجع إلى مفاتيح قديمة قد تحتفظ بيوزر حُذف من واتساب.
    if item.get("username_lookup_status") == "ok" and "username" in item:
        value = str(item.get("username") or "").strip().lstrip("@")
        return value if value.lower() not in ("no data", "none", "null") else ""
    for key in ("username", "wa_username", "whatsapp_username", "user_name", "my_username"):
        value = str(item.get(key) or "").strip().lstrip("@")
        if value and value.lower() not in ("no data", "none", "null"):
            return value
    return ""


def account_has_username_or_unverified(item: dict) -> bool:
    # لا نعتبر الحساب الفاشل في قراءة بياناته فارغاً؛ فقط القراءة الناجحة
    # التي أكدت عدم وجود يوزر تسمح بإدخاله في الفحص التلقائي.
    if item.get("username_lookup_status") == "error":
        return True
    return bool(account_username(item))


def account_username_label(item: dict) -> str:
    # لا تعرض يوزراً قديماً كأنه الحالي إذا فشل آخر تحديث من واتساب.
    if item.get("username_lookup_status") == "error":
        return "تعذر التحقق"
    username = account_username(item)
    if username:
        return "@" + username
    return "No data"


async def refresh_account_usernames(accounts: dict, slots=None, owner_id=None) -> dict:
    """Refresh WhatsApp data without overwriting concurrent scan/add/delete updates."""
    owner_id = owner_id or DEVELOPER_ID
    refresh_owner_key = str(owner_id)
    if refresh_owner_key in _ACTIVE_ACCOUNT_REFRESH_USERS:
        log.debug("Skipping overlapping WhatsApp account refresh for owner %s", refresh_owner_key)
        return accounts
    _ACTIVE_ACCOUNT_REFRESH_USERS.add(refresh_owner_key)
    try:
        selected = [str(slot) for slot in (slots if slots is not None else accounts.keys()) if str(slot) in accounts]
        semaphore = asyncio.Semaphore(4)

        async def refresh_one(slot: str):
            async with semaphore:
                bridge_slot = whatsapp_session_slot(owner_id, slot, accounts[slot])
                try:
                    result = await bridge_manager.for_user(owner_id).request("status", slot=bridge_slot)
                    return bridge_slot, result, None
                except Exception as exc:
                    log.error("Account refresh failed for WhatsApp slot %s: %s", slot, exc)
                    return bridge_slot, None, str(exc)

        if not selected:
            return accounts

        results = await asyncio.gather(*(refresh_one(slot) for slot in selected))
        # The visible number may have changed while WhatsApp requests were pending.
        # Match by immutable bridge_slot and merge into the newest accounts file.
        latest = load_accounts(owner_id)
        for bridge_slot, result, error in results:
            target_slot = next((
                str(saved_slot) for saved_slot, saved_item in latest.items()
                if whatsapp_session_slot(owner_id, str(saved_slot), saved_item) == bridge_slot
            ), None)
            if target_slot is None:
                continue
            item = latest[target_slot]
            if error is not None:
                # A status request can time out while waiting behind an active scan
                # operation in the per-slot queue. That does not prove the WhatsApp
                # session disconnected, so preserve the last confirmed account state.
                if "لم يرسل نتيجة خلال" in error:
                    continue
                item["username_lookup_status"] = "error"
                item["username_lookup_error"] = error[:180]
                item["status"] = "تعذر الاتصال"
                continue

            lookup_error = str(result.get("usernameLookupError") or result.get("error") or "")
            confirmed_empty = "not found" in lookup_error.lower()
            if result.get("usernameLookupOk") or confirmed_empty:
                value = str(result.get("username") or "").strip().lstrip("@")
                item["username"] = value
                item["username_lookup_status"] = "ok"
                if not value:
                    for legacy_key in ("wa_username", "whatsapp_username", "user_name", "my_username"):
                        item.pop(legacy_key, None)
                item.pop("username_lookup_error", None)
            else:
                item["username_lookup_status"] = "error"
                item["username_lookup_error"] = (
                    lookup_error or "تعذر قراءة اليوزر من واتساب"
                )[:180]
            if result.get("connected"):
                item["status"] = "متصل"
            elif result.get("registered"):
                item["status"] = "تم الاقتران؛ جاري الاتصال"
            else:
                item["status"] = "بانتظار إكمال الاقتران"

        save_accounts(latest, owner_id)
        accounts.clear()
        accounts.update(latest)
        return accounts

    finally:
        _ACTIVE_ACCOUNT_REFRESH_USERS.discard(refresh_owner_key)


def accounts_without_username(accounts: dict) -> int:
    return sum(1 for item in accounts.values() if not account_has_username_or_unverified(item))


async def start_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE):
    message = update.message
    user = update.effective_user
    if not message or not user:
        return

    if is_dev(update):
        context.user_data.clear()
        await message.reply_text(
            "<b>مرحباً بك عزيزي المطور ❤️</b>\n"
            "إليك لوحة التحكم الخاصة بك، اختر الأمر من الكيبورد بالأسفل.",
            parse_mode="HTML", reply_markup=developer_reply_keyboard()
        )
        return

    # حماية من تكرار /start: أكثر من 5 مرات خلال 60 ثانية يفعّل حظراً لمدة 5 دقائق.
    # أثناء الحظر نتجاهل /start تماماً، ولا نرسل ردوداً إضافية.
    rate_lock = context.application.bot_data.setdefault("start_rate_lock", asyncio.Lock())
    async with rate_lock:
        rate_state = load_bot_state()
        rate_limits = rate_state.setdefault("start_rate_limits", {})
        rate_key = str(user.id)
        now_ts = datetime.now(timezone.utc).timestamp()
        entry = rate_limits.get(rate_key, {})
        try:
            banned_until = float(entry.get("banned_until", 0))
            window_start = float(entry.get("window_start", 0))
            count = int(entry.get("count", 0))
        except (AttributeError, TypeError, ValueError):
            banned_until, window_start, count = 0.0, 0.0, 0

        if now_ts < banned_until:
            return

        if now_ts - window_start >= 60 or now_ts < window_start:
            window_start, count = now_ts, 0

        count += 1
        if count > 5:
            rate_limits[rate_key] = {
                "window_start": window_start,
                "count": count,
                "banned_until": now_ts + 300,
            }
            save_bot_state(rate_state)
            await message.reply_text("🚫 تم حظرك من البوت لمدة 5 دقائق بسبب تكرار الضغط على /start.")
            return

        rate_limits[rate_key] = {
            "window_start": window_start,
            "count": count,
            "banned_until": 0,
        }
        save_bot_state(rate_state)

    try:
        state, is_new = register_started_user(user)
    except Exception as exc:
        # لا نترك /start بلا رد إذا تعذر تحديث سجل المستخدمين.
        log.exception("تعذر تسجيل مستخدم جديد عند /start: %s", exc)
        state, is_new = load_bot_state(), False
    # أرسل إشعار الانضمام المعلّق، وأعد المحاولة في /start لاحقاً إذا فشل الإرسال.
    user_record = (state.get("users") or {}).get(str(user.id), {})
    if user_record.get("join_notice_pending"):
        full_name = " ".join(x for x in (user.first_name, user.last_name) if x).strip() or "بدون اسم"
        username = "@" + user.username if user.username else "بدون يوزر"
        joined_at = user_record.get("joined_at")
        try:
            joined_datetime = datetime.fromisoformat(joined_at) if joined_at else cairo_now()
        except (TypeError, ValueError):
            joined_datetime = cairo_now()
        join_text = (
            "<b>👤 انضم شخص جديد للبوت..!</b>\n\n"
            f"┓▣ الاسم : {html.escape(full_name)}\n"
            f"│▣ اليوزر : {html.escape(username)}\n"
            f"│▣ الايدي : <code>{user.id}</code>\n"
            f"┛▣ الوقت : {format_cairo_datetime(joined_datetime)}"
        )
        try:
            await context.bot.send_message(chat_id=DEVELOPER_ID, text=join_text, parse_mode="HTML")
            latest_state = load_bot_state()
            latest_user = latest_state.setdefault("users", {}).get(str(user.id))
            if isinstance(latest_user, dict):
                latest_user["join_notice_pending"] = False
                latest_user["join_notice_sent_at"] = datetime.now(timezone.utc).timestamp()
                save_bot_state(latest_state)
        except Exception as exc:
            log.warning("تعذر إرسال إشعار عضو جديد للمطور؛ ستتم إعادة المحاولة عند /start: %s", exc)

    # إذا كان الاشتراك فُعّل قبل أن يفتح المستخدم البوت، أرسل إشعار التفعيل مرة واحدة فقط.
    await send_pending_subscription_notice(user, context, state)
    if not user_is_allowed(user, state):
        log.info("/start received from non-subscribed user while free mode is disabled")
        await send_free_disabled(message, context)
        return

    # صفحة البداية موحّدة للمستخدمين المسموح لهم: رسالة الترحيب وأزرار الوظائف فقط.
    # لا نعرض عبارة "الوضع المجاني متاح" داخل /start.

    log.info(
        "/start: user=%s access=%s free_mode=%s",
        user.id,
        "subscription" if get_user_subscription(user, state)[1] else "free",
        "disabled" if state.get("free_disabled") else "enabled",
    )
    await message.reply_text(
        HOME_TEXT,
        parse_mode="HTML",
        reply_markup=home_keyboard(),
    )


@subscription_required
async def accounts_view(update: Update, context: ContextTypes.DEFAULT_TYPE):
    q = update.callback_query
    owner_id = update.effective_user.id
    accounts = load_accounts(owner_id)
    if not accounts:
        # نافذة تنبيه من تيليجرام بزر «حسناً» دون إرسال أو تعديل أي رسالة.
        await q.answer("لم تقم بإضافة أي حساب في البوت", show_alert=True)
        return
    await q.answer()

    page_size = 6
    try:
        page = int(q.data.split(":", 1)[1]) if ":" in q.data else 0
    except ValueError:
        page = 0
    ordered = sorted(accounts.items(), key=lambda x: int(x[0]))
    pages = max(1, (len(ordered) + page_size - 1) // page_size)
    page = max(0, min(page, pages - 1))
    subset = ordered[page * page_size:(page + 1) * page_size]

    # اقرأ اليوزر مباشرة من واتساب قبل العرض. فشل الاستعلام يظهر كـ «تعذر التحقق»
    # ولا يتحول خطأ الاتصال إلى No data بالخطأ.
    await q.edit_message_text("⏳ جاري الاتصال بالحسابات وقراءة اليوزرات من واتساب...")
    await refresh_account_usernames(accounts, [slot for slot, _item in subset], owner_id)
    ordered = sorted(accounts.items(), key=lambda x: int(x[0]))
    pages = max(1, (len(ordered) + page_size - 1) // page_size)
    page = max(0, min(page, pages - 1))
    subset = ordered[page * page_size:(page + 1) * page_size]

    lines = [f"<u><b>الصفحة رقم [ {page + 1} ]</b></u>", ""]
    entries = []
    for number, (slot, item) in enumerate(subset, start=page * page_size + 1):
        phone = phone_spoiler_html(item.get("phone", "Unknown"))
        username = html.escape(account_username_label(item))
        status = html.escape(str(item.get("status", "غير معروف")))
        entries.append(f"<b>{number}.</b> {phone} — {username} — {status}")
    # اعرض كل حساب في سطر مستقل مع مسافة واضحة بين الحسابات.
    lines.extend([entry for pair in entries for entry in (pair, "")][:-1])

    rows = []
    nav = []
    if page > 0:
        nav.append(styled_button("⬅️ السابق", callback_data=f"accounts:{page - 1}"))
    if page + 1 < pages:
        nav.append(styled_button("التالي ➡️", callback_data=f"accounts:{page + 1}"))
    if nav:
        rows.append(nav)
    rows.append([styled_button("🔄 تحديث الاقتران والبيانات", callback_data=f"accounts_refresh:{page}")])
    rows.append([styled_button("⬅️ رجوع", callback_data="home")])
    try:
        await q.edit_message_text(
            "\n".join(lines),
            parse_mode="HTML",
            reply_markup=InlineKeyboardMarkup(rows),
        )
    except BadRequest as exc:
        # تيليجرام يرفض التعديل إذا كان النص والأزرار مطابقين تماماً للحالي.
        # هذه حالة طبيعية عند إعادة الضغط على نفس الصفحة، لذلك نتجاهلها فقط.
        if "message is not modified" not in str(exc).lower():
            raise

@subscription_required
async def accounts_refresh(update: Update, context: ContextTypes.DEFAULT_TYPE):
    q = update.callback_query
    owner_id = update.effective_user.id
    accounts = load_accounts(owner_id)
    if not accounts:
        await q.answer("لا توجد حسابات لتحديثها", show_alert=True)
        return
    try:
        page = max(0, int(q.data.split(":", 1)[1]))
    except (ValueError, IndexError):
        page = 0
    ordered = sorted(accounts.items(), key=lambda x: int(x[0]))
    page_size = 6
    pages = max(1, (len(ordered) + page_size - 1) // page_size)
    page = min(page, pages - 1)
    subset = ordered[page * page_size:(page + 1) * page_size]
    await q.answer("جاري تحديث بيانات الحسابات من واتساب...")
    try:
        await q.edit_message_text("⏳ جاري تحديث الاقتران واليوزرات وحالة الاتصال لكل حساباتك...")
    except BadRequest as exc:
        if "message is not modified" not in str(exc).lower():
            raise
    await refresh_account_usernames(accounts, owner_id=owner_id)
    # أعد بناء الصفحة من أحدث قائمة؛ ربما تغير الترقيم أثناء التحديث.
    ordered = sorted(accounts.items(), key=lambda x: int(x[0]))
    pages = max(1, (len(ordered) + page_size - 1) // page_size)
    page = min(page, pages - 1)
    subset = ordered[page * page_size:(page + 1) * page_size]
    lines = [f"<u><b>الصفحة رقم [ {page + 1} ]</b></u>", ""]
    entries = []
    for number, (slot, item) in enumerate(subset, start=page * page_size + 1):
        phone = phone_spoiler_html(item.get("phone", "Unknown"))
        username = html.escape(account_username_label(item))
        entries.append(f"<b>{number}.</b> {phone} — {username} — {html.escape(str(item.get('status', 'غير معروف')))}")
    lines.extend([entry for pair in entries for entry in (pair, "")][:-1])
    rows = []
    nav = []
    if page > 0:
        nav.append(styled_button("⬅️ السابق", callback_data=f"accounts:{page - 1}"))
    if page + 1 < pages:
        nav.append(styled_button("التالي ➡️", callback_data=f"accounts:{page + 1}"))
    if nav:
        rows.append(nav)
    rows.append([styled_button("🔄 تحديث الاقتران والبيانات", callback_data=f"accounts_refresh:{page}")])
    rows.append([styled_button("⬅️ رجوع", callback_data="home")])
    await q.edit_message_text("\n".join(lines), parse_mode="HTML", reply_markup=InlineKeyboardMarkup(rows))


@subscription_required
async def add_account_start(update: Update, context: ContextTypes.DEFAULT_TYPE):
    q = update.callback_query
    await q.answer()
    # ابدأ تجهيز Node ومكتبة واتساب أثناء كتابة المستخدم لرقم الهاتف، لتقليل انتظار طلب الكود.
    async def warmup_bridge():
        try:
            await bridge_manager.for_user(update.effective_user.id).start()
        except Exception as exc:
            log.warning("تعذر تجهيز جسر واتساب مسبقاً: %s", exc)
    context.application.create_task(warmup_bridge(), name="whatsapp-bridge-warmup")
    accounts = load_accounts(update.effective_user.id)
    if len(accounts) >= MAX_ACCOUNTS:
        await q.edit_message_text(f"وصلت للحد الأقصى: {MAX_ACCOUNTS} حساب.")
        return
    context.user_data["flow"] = "new_phone"
    await q.edit_message_text(
        "أرسل رقم واتساب مع مفتاح الدولة، أرقام فقط وبدون + أو مسافات.\n"
        "مثال: 201001234567\n\n"
        "بعدها سيظهر كود الاقتران. أدخله من واتساب > الأجهزة المرتبطة > ربط جهاز > الربط برقم الهاتف.",
        reply_markup=InlineKeyboardMarkup([[styled_button("⬅️ رجوع", callback_data="home")]])
    )


@subscription_required
async def delete_start(update: Update, context: ContextTypes.DEFAULT_TYPE):
    q = update.callback_query
    if not load_accounts(update.effective_user.id):
        # نافذة تنبيه من تيليجرام بزر «حسناً» دون إرسال أو تعديل أي رسالة.
        await q.answer("لم تقم بإضافة أي حساب في البوت", show_alert=True)
        return
    await q.answer()
    context.user_data["flow"] = "delete_phone"
    context.user_data.pop("delete_target_slot", None)
    await q.edit_message_text(
        "أرسل رقم حساب واتساب المراد حذفه، مع مفتاح الدولة وبدون + أو مسافات.",
        reply_markup=InlineKeyboardMarkup([[styled_button("⬅️ رجوع", callback_data="home")]])
    )


@subscription_required
async def bulk_start(update: Update, context: ContextTypes.DEFAULT_TYPE):
    q = update.callback_query
    owner_id = update.effective_user.id
    accounts = load_accounts(owner_id)
    if not accounts:
        await q.answer("لم تقم بإضافة أي حساب في البوت", show_alert=True)
        return
    active = context.application.bot_data.setdefault("manual_queues", {}).get(owner_id)
    if active and not active.get("cancelled"):
        await q.answer()
        await q.edit_message_text(
            "توجد عملية فحص نشطة بالفعل. يمكنك عرضها وإلغاؤها لبدء فحص جديد.",
            reply_markup=InlineKeyboardMarkup([[
                styled_button("📋 عملية الفحص النشطة", callback_data="active_scan_confirm")
            ], [
                styled_button("⬅️ رجوع", callback_data="home")
            ]]),
        )
        return
    await q.answer()
    context.user_data["bulk_selected_slots"] = []
    context.user_data["bulk_auto_mode"] = True
    context.user_data["flow"] = "bulk_choose"
    await render_bulk_account_choice(q, context)


async def active_scan_confirm(update: Update, context: ContextTypes.DEFAULT_TYPE):
    q = update.callback_query
    qdata = context.application.bot_data.setdefault("manual_queues", {}).get(update.effective_user.id)
    if not qdata or qdata.get("cancelled"):
        await q.answer("لا توجد عملية فحص نشطة حالياً.", show_alert=True)
        await q.edit_message_text("لا توجد عملية فحص نشطة.", reply_markup=home_keyboard())
        return
    await q.answer()
    await q.edit_message_text(
        "هل تريد إلغاء عملية الفحص النشطة والبدء في فحص جديد؟",
        reply_markup=InlineKeyboardMarkup([[
            styled_button("نعم", callback_data="active_scan_yes"),
            styled_button("لا", callback_data="active_scan_no"),
        ]]),
    )


async def active_scan_no(update: Update, context: ContextTypes.DEFAULT_TYPE):
    q = update.callback_query
    await q.answer("تم الإبقاء على الفحص الحالي.")
    await q.edit_message_text("تم الإبقاء على عملية الفحص النشطة.", reply_markup=home_keyboard())


async def active_scan_yes(update: Update, context: ContextTypes.DEFAULT_TYPE):
    q = update.callback_query
    owner_id = update.effective_user.id
    queues = context.application.bot_data.setdefault("manual_queues", {})
    qdata = queues.get(owner_id)
    if qdata:
        await stop_active_scan(context, owner_id, qdata)
    for key in ("bulk_usernames", "bulk_slots", "bulk_slot", "flow"):
        context.user_data.pop(key, None)
    await q.answer("تم إلغاء الفحص السابق.")
    accounts = load_accounts(owner_id)
    if not accounts:
        await q.edit_message_text("تم إلغاء الفحص السابق، لكن لا توجد حسابات لبدء فحص جديد.", reply_markup=home_keyboard())
        return
    context.user_data["bulk_selected_slots"] = []
    context.user_data["bulk_auto_mode"] = True
    context.user_data["flow"] = "bulk_choose"
    await render_bulk_account_choice(q, context)


async def render_bulk_account_choice(q, context):
    accounts = load_accounts(q.from_user.id)
    selected = set(context.user_data.get("bulk_selected_slots", []))
    auto_mode = bool(context.user_data.get("bulk_auto_mode", True))
    rows = [
        [styled_button("☑️ اختيار حساب", callback_data="bulk_pick_accounts"),
         styled_button("➕ إضافة الكل", callback_data="bulk_select_all")],
        [styled_button("🤖 الأوتوماتيك: " + ("مفعل ✅" if auto_mode else "معطل ⛔"), callback_data="bulk_auto_toggle")],
    ]
    for slot, item in sorted(accounts.items(), key=lambda pair: int(pair[0])):
        mark = "✅" if slot in selected else "▫️"
        uname = account_username(item)
        status = "تعذر التحقق" if item.get("username_lookup_status") == "error" else ("عليه يوزر" if uname else "بدون يوزر")
        rows.append([styled_button(f"{mark} حساب {slot} — {status}", callback_data=f"bulk_slot_toggle:{slot}")])
    rows.append([styled_button("📄 متابعة وإرسال TXT", callback_data="bulk_confirm_slots")])
    rows.append([styled_button("❌ إلغاء", callback_data="cancel_bulk")])
    text = (
        "اختر الحسابات التي تريد فحصها.\n"
        "زر (إضافة الكل) يحدد الحسابات التي لا يوجد عليها يوزر فقط.\n"
        "في وضع الأوتوماتيك تُفحص الحسابات المحددة معاً؛ كل حساب يأخذ يوزراً مختلفاً من الملف في نفس الدفعة.\n"
        "إذا تم حفظ يوزر على حساب، يخرج من الفحص وتكمل الحسابات الباقية بالدفعات التالية.\n\n"
        f"الحسابات المحددة: {len(selected)}"
    )
    await q.edit_message_text(text, reply_markup=InlineKeyboardMarkup(rows))


@subscription_required
async def bulk_pick_accounts(update: Update, context: ContextTypes.DEFAULT_TYPE):
    q = update.callback_query
    await q.answer("حدد الحسابات من القائمة ثم اضغط متابعة")
    await render_bulk_account_choice(q, context)


@subscription_required
async def bulk_slot_toggle(update: Update, context: ContextTypes.DEFAULT_TYPE):
    q = update.callback_query
    await q.answer()
    slot = q.data.split(":", 1)[1]
    owner_id = update.effective_user.id
    accounts = load_accounts(owner_id)
    if slot not in accounts:
        await q.answer("الحساب لم يعد موجوداً", show_alert=True)
        return
    selected = set(context.user_data.get("bulk_selected_slots", []))
    if slot in selected:
        selected.remove(slot)
    else:
        selected.add(slot)
    context.user_data["bulk_selected_slots"] = sorted(selected, key=int)
    await render_bulk_account_choice(q, context)


@subscription_required
async def bulk_select_all(update: Update, context: ContextTypes.DEFAULT_TYPE):
    q = update.callback_query
    await q.answer()
    accounts = load_accounts(update.effective_user.id)
    context.user_data["bulk_selected_slots"] = [
        slot for slot, item in sorted(accounts.items(), key=lambda pair: int(pair[0]))
        if not account_has_username_or_unverified(item)
    ]
    context.user_data["bulk_auto_mode"] = True
    await render_bulk_account_choice(q, context)


@subscription_required
async def bulk_auto_toggle(update: Update, context: ContextTypes.DEFAULT_TYPE):
    q = update.callback_query
    await q.answer()
    context.user_data["bulk_auto_mode"] = not bool(context.user_data.get("bulk_auto_mode", True))
    await render_bulk_account_choice(q, context)


@subscription_required
async def bulk_confirm_slots(update: Update, context: ContextTypes.DEFAULT_TYPE):
    q = update.callback_query
    await q.answer()
    accounts = load_accounts(update.effective_user.id)
    selected = [s for s in context.user_data.get("bulk_selected_slots", []) if s in accounts]
    if not selected:
        await q.answer("اختر حساباً واحداً على الأقل أو اضغط إضافة الكل", show_alert=True)
        return
    context.user_data["bulk_slots"] = selected
    context.user_data["flow"] = "bulk_file"
    await q.edit_message_text(
        "أرسل ملف اليوزرات بصيغة TXT.\n"
        f"عدد الحسابات المحددة: {len(selected)}\n"
        f"وضع الأوتوماتيك: {'مفعل' if context.user_data.get('bulk_auto_mode', True) else 'معطل'}",
        reply_markup=InlineKeyboardMarkup([[styled_button("❌ إلغاء", callback_data="cancel_bulk")]])
    )


@subscription_required
async def account_view(update: Update, context: ContextTypes.DEFAULT_TYPE):
    q = update.callback_query
    await q.answer()
    slot = q.data.split(":", 1)[1]
    item = load_accounts(update.effective_user.id).get(slot)
    if not item:
        await q.edit_message_text("الحساب غير موجود.", reply_markup=home_keyboard())
        return
    await q.edit_message_text(
        f"📱 <b>الحساب {slot}</b>\nرقم الهاتف: {phone_spoiler_html(item.get('phone', ''))}\n"
        f"اليوزر: {html.escape(account_username_label(item))}\n"
        f"الحالة: {item.get('status', 'غير معروف')}",
        parse_mode="HTML",
        reply_markup=account_keyboard(slot),
    )


async def account_view_from_callback(q, slot: str, item: dict):
    await q.edit_message_text(
        f"📱 <b>الحساب {slot}</b>\nرقم الهاتف: {phone_spoiler_html(item.get('phone', ''))}\n"
        f"اليوزر: {html.escape(account_username_label(item))}\n"
        f"الحالة: {item.get('status', 'غير معروف')}",
        parse_mode="HTML",
        reply_markup=account_keyboard(slot),
    )


@subscription_required
async def username_start(update: Update, context: ContextTypes.DEFAULT_TYPE):
    q = update.callback_query
    await q.answer()
    slot = q.data.split(":", 1)[1]
    if slot not in load_accounts(update.effective_user.id):
        await q.edit_message_text("الحساب غير موجود.")
        return
    context.user_data["flow"] = "username"
    context.user_data["selected_slot"] = slot
    await q.edit_message_text(
        f"أرسل اليوزر الذي تريد تعيينه للحساب {slot}.\n"
        "سيتم حفظه تلقائياً بعد التحقق من صلاحيته، دون الحاجة إلى تأكيد يدوي."
    )


@subscription_required
async def refresh_account(update: Update, context: ContextTypes.DEFAULT_TYPE):
    q = update.callback_query
    await q.answer("جاري الاقتران والتحقق من الحساب...")
    slot = q.data.split(":", 1)[1]
    owner_id = update.effective_user.id
    accounts = load_accounts(owner_id)
    if slot not in accounts:
        await q.edit_message_text("الحساب غير موجود.")
        return
    try:
        await q.edit_message_text("⏳ انتظر، جاري الاقتران بالحساب والتحقق من اتصال واتساب...")
    except BadRequest as exc:
        if "message is not modified" not in str(exc).lower():
            raise
    bridge_slot = whatsapp_session_slot(owner_id, slot, accounts[slot])
    try:
        result = await bridge_manager.for_user(owner_id).request("status", slot=bridge_slot)
        # Reload and locate the same immutable session in case another deletion
        # compacted visible account numbers while the WhatsApp request was pending.
        accounts = load_accounts(owner_id)
        current_slot = next((
            str(saved_slot) for saved_slot, saved_item in accounts.items()
            if whatsapp_session_slot(owner_id, str(saved_slot), saved_item) == bridge_slot
        ), None)
        if current_slot is None:
            await q.edit_message_text("الحساب لم يعد موجوداً في القائمة.", reply_markup=home_keyboard())
            return
        item = accounts[current_slot]
        # لا تمسح القيمة المحفوظة إذا فشل طلب القراءة، لكن احفظ القيمة الفارغة
        # عندما تؤكد المكتبة بنجاح أن الحساب لا يملك يوزراً (null).
        lookup_error = str(result.get("usernameLookupError") or result.get("error") or "")
        confirmed_empty = "not found" in lookup_error.lower()
        if result.get("usernameLookupOk") or confirmed_empty:
            item["username"] = str(result.get("username") or "").strip().lstrip("@")
            item["username_lookup_status"] = "ok"
            if not item["username"]:
                for legacy_key in ("wa_username", "whatsapp_username", "user_name", "my_username"):
                    item.pop(legacy_key, None)
            item.pop("username_lookup_error", None)
        else:
            item["username_lookup_status"] = "error"
            item["username_lookup_error"] = (
                lookup_error or "تعذر قراءة اليوزر من واتساب"
            )[:180]
        if result.get("connected"):
            item["status"] = "متصل"
        elif result.get("registered"):
            item["status"] = "تم الاقتران؛ جاري الاتصال"
        else:
            item["status"] = "بانتظار إكمال الاقتران"
        save_accounts(accounts, owner_id)
        await account_view_from_callback(q, current_slot, item)
    except Exception as exc:
        await q.edit_message_text(f"تعذر تحديث الحالة: {exc}", reply_markup=home_keyboard())


@subscription_required
async def delete_account(update: Update, context: ContextTypes.DEFAULT_TYPE):
    q = update.callback_query
    await q.answer()
    slot = q.data.split(":", 1)[1]
    item = load_accounts(update.effective_user.id).get(slot)
    if not item:
        await q.edit_message_text("الحساب غير موجود.", reply_markup=home_keyboard())
        return
    context.user_data["flow"] = "delete_phone"
    context.user_data["delete_target_slot"] = slot
    await q.edit_message_text(
        f"أرسل رقم الهاتف لحذف الحساب {slot}:\n<code>{item.get('phone', '')}</code>",
        parse_mode="HTML",
        reply_markup=InlineKeyboardMarkup([[styled_button("⬅️ رجوع", callback_data="home")]]),
    )


async def delete_account_now(message, context: ContextTypes.DEFAULT_TYPE, slot: str, owner_id: int):
    accounts = load_accounts(owner_id)
    if slot not in accounts:
        context.user_data.clear()
        await message.reply_text("الحساب غير موجود بالفعل.", reply_markup=home_keyboard())
        return
    bridge_slot = whatsapp_session_slot(owner_id, slot, accounts[slot])
    try:
        result = await bridge_manager.for_user(owner_id).request("delete", slot=bridge_slot)
    except Exception as exc:
        await message.reply_text(f"❌ تعذر حذف الحساب: {exc}\nلم أحذف بياناته من القائمة.")
        return
    # Reload after the awaited bridge request so a scan save made meanwhile is preserved.
    accounts = load_accounts(owner_id)
    current_slot = next((
        str(saved_slot) for saved_slot, saved_item in accounts.items()
        if whatsapp_session_slot(owner_id, str(saved_slot), saved_item) == bridge_slot
    ), None)
    if current_slot is None:
        context.user_data.clear()
        await message.reply_text("تم حذف الحساب بالفعل من القائمة.", reply_markup=home_keyboard())
        return
    accounts.pop(current_slot, None)
    accounts, slot_mapping = compact_account_slots(accounts, owner_id)
    save_accounts(accounts, owner_id)
    remap_active_scan_slots(context, owner_id, slot_mapping)
    context.user_data.clear()
    if result.get("remotelyLoggedOut"):
        text = "<b>تم حذف الحساب وتسجيل خروجه من واتساب.</b>"
    else:
        text = (
            "<b>تم حذف الحساب من البوت ومسح الجلسة المحفوظة.</b>\n"
            "⚠️ لم يكن اتصال واتساب متاحاً لتسجيل الخروج عن بُعد. "
            "لو الجهاز ما زال ظاهراً في واتساب، افصله من «الأجهزة المرتبطة» في الهاتف."
        )
    await message.reply_text(text, parse_mode="HTML")


@subscription_required
async def delete_account_yes(update: Update, context: ContextTypes.DEFAULT_TYPE):
    q = update.callback_query
    await q.answer()
    slot = context.user_data.get("pending_delete_slot") or q.data.split(":", 1)[1]
    owner_id = update.effective_user.id
    accounts = load_accounts(owner_id)
    if slot not in accounts:
        await q.edit_message_text("الحساب غير موجود بالفعل.", reply_markup=home_keyboard())
        return
    bridge_slot = whatsapp_session_slot(owner_id, slot, accounts[slot])
    try:
        result = await bridge_manager.for_user(owner_id).request("delete", slot=bridge_slot)
    except Exception as exc:
        await q.edit_message_text(f"❌ تعذر حذف الحساب: {exc}\nلم أحذف بياناته من القائمة.")
        return
    # Reload after the awaited bridge request so a scan save made meanwhile is preserved.
    accounts = load_accounts(owner_id)
    current_slot = next((
        str(saved_slot) for saved_slot, saved_item in accounts.items()
        if whatsapp_session_slot(owner_id, str(saved_slot), saved_item) == bridge_slot
    ), None)
    if current_slot is None:
        context.user_data.clear()
        await q.edit_message_text("تم حذف الحساب بالفعل من القائمة.", reply_markup=home_keyboard())
        return
    accounts.pop(current_slot, None)
    accounts, slot_mapping = compact_account_slots(accounts, owner_id)
    save_accounts(accounts, owner_id)
    remap_active_scan_slots(context, owner_id, slot_mapping)
    context.user_data.clear()
    if result.get("remotelyLoggedOut"):
        text = "<b>تم حذف الحساب وتسجيل خروجه من واتساب.</b>"
    else:
        text = (
            "<b>تم حذف الحساب من البوت ومسح الجلسة المحفوظة.</b>\n"
            "⚠️ لم يكن اتصال واتساب متاحاً لتسجيل الخروج عن بُعد. "
            "لو الجهاز ما زال ظاهراً في واتساب، افصله من «الأجهزة المرتبطة» في الهاتف."
        )
    await q.edit_message_text(text, parse_mode="HTML")


async def cancel_delete(update: Update, context: ContextTypes.DEFAULT_TYPE):
    q = update.callback_query
    await q.answer("تم الإلغاء")
    context.user_data.pop("pending_delete_slot", None)
    context.user_data.pop("delete_target_slot", None)
    context.user_data.pop("flow", None)
    await q.edit_message_text("تم إلغاء عملية فصل الحساب.", reply_markup=home_keyboard())


async def toggle_free_mode(update: Update, context: ContextTypes.DEFAULT_TYPE):
    q = update.callback_query
    if not is_dev(update):
        return await deny(update)
    await q.answer()
    state = load_bot_state()
    state["free_disabled"] = (q.data == "free_disable")
    save_bot_state(state)
    status = "تم تفعيل نظام الاشتراك؛ المستخدمون يحتاجون اشتراكاً نشطاً." if state["free_disabled"] else "تم تعطيل نظام الاشتراك؛ الوضع المجاني متاح للجميع."
    await q.edit_message_text("<b>" + status + "</b>", parse_mode="HTML", reply_markup=home_keyboard())


async def admin_add_subscription_start(update: Update, context: ContextTypes.DEFAULT_TYPE):
    q = update.callback_query
    if not is_dev(update):
        return await deny(update)
    await q.answer()
    context.user_data["admin_flow"] = "sub_target"
    context.user_data.pop("flow", None)
    for key in ("sub_target_key", "sub_target_id", "sub_unit"):
        context.user_data.pop(key, None)
    await q.edit_message_text(
        "<b>ارسل يوزر الشخص أو الآيدي الرقمي لتفعيل الاشتراك له.</b>",
        parse_mode="HTML", reply_markup=admin_cancel_keyboard(),
    )


async def admin_remove_subscription_start(update: Update, context: ContextTypes.DEFAULT_TYPE):
    q = update.callback_query
    if not is_dev(update):
        return await deny(update)
    await q.answer()
    context.user_data["admin_flow"] = "unsub_target"
    context.user_data.pop("flow", None)
    for key in ("sub_target_key", "sub_target_id", "sub_unit"):
        context.user_data.pop(key, None)
    await q.edit_message_text(
        "<b>ارسل يوزر الشخص أو الآيدي الرقمي لتعطيل اشتراكه.</b>",
        parse_mode="HTML", reply_markup=admin_cancel_keyboard(),
    )


async def admin_cancel_flow(update: Update, context: ContextTypes.DEFAULT_TYPE):
    q = update.callback_query
    if not is_dev(update):
        return await deny(update)
    await q.answer("تم الإلغاء")
    for key in ("admin_flow", "sub_target_key", "sub_target_id", "sub_unit"):
        context.user_data.pop(key, None)
    await q.edit_message_text("تم إلغاء العملية.", reply_markup=home_keyboard())


async def subscription_unit_selected(update: Update, context: ContextTypes.DEFAULT_TYPE):
    q = update.callback_query
    if not is_dev(update):
        return await deny(update)
    await q.answer()
    unit = q.data.split(":", 1)[1]
    unit_names = {"minutes": "دقائق", "hours": "ساعات", "days": "أيام"}
    if unit not in unit_names or context.user_data.get("admin_flow") != "sub_unit":
        await q.edit_message_text("انتهت صلاحية العملية. ابدأ من جديد.", reply_markup=home_keyboard())
        return
    context.user_data["sub_unit"] = unit
    context.user_data["admin_flow"] = "sub_amount"
    await q.edit_message_text(
        f"<b>ارسل عدد {unit_names[unit]} للاشتراك.</b>\nمثال: 1",
        parse_mode="HTML", reply_markup=admin_cancel_keyboard(),
    )


async def contact_mode_toggle(update: Update, context: ContextTypes.DEFAULT_TYPE):
    q = update.callback_query
    if not is_dev(update):
        return await deny(update)
    await q.answer()
    state = load_bot_state()
    state["contact_enabled"] = (q.data == "contact_enable")
    save_bot_state(state)
    status = "التواصل مع المطور مفعّل؛ رسائل المستخدمين ستصل إليك محوّلة." if state["contact_enabled"] else "تم تعطيل استقبال رسائل المستخدمين."
    await q.edit_message_text("<b>" + status + "</b>", parse_mode="HTML", reply_markup=home_keyboard())


async def bot_status(update: Update, context: ContextTypes.DEFAULT_TYPE):
    q = update.callback_query
    if not is_dev(update):
        return await deny(update)
    await q.answer()
    state = load_bot_state()
    now_ts = datetime.now(timezone.utc).timestamp()
    active = sum(1 for entry in state.get("subscriptions", {}).values() if _subscription_expiry(entry) > now_ts)
    expired = sum(1 for entry in state.get("subscriptions", {}).values() if _subscription_expiry(entry) <= now_ts)
    free_status = "معطل — الاشتراك مطلوب" if state.get("free_disabled") else "مفتوح للجميع"
    contact_status = "مفعّل 🟢" if state.get("contact_enabled") else "معطّل 🔴"
    text = (
        "<b>📊 إحصائيات وحالة البوت</b>\n\n"
        f"👥 عدد الأشخاص الذين دخلوا البوت: <b>{len(state.get('users', {}))}</b>\n"
        f"💎 الاشتراكات النشطة: <b>{active}</b>\n"
        f"⌛ الاشتراكات المنتهية: <b>{expired}</b>\n"
        f"🔐 حالة نظام الاشتراك: <b>{free_status}</b>\n"
        f"📨 التواصل مع المطور: <b>{contact_status}</b>\n"
        f"📱 حسابات واتساب المضافة: <b>{len(load_accounts())}</b>"
    )
    await q.edit_message_text(text, parse_mode="HTML", reply_markup=home_keyboard())



def restart_running_process() -> None:
    """Replace this process with a fresh copy while preserving screen streams and lock FD."""
    script = str(Path(__file__).resolve())
    os.execv(sys.executable, [sys.executable, script, *sys.argv[1:]])

async def developer_update(update: Update, context: ContextTypes.DEFAULT_TYPE):
    q = update.callback_query
    if not is_dev(update):
        return await deny(update)
    await q.answer("جاري إعادة تشغيل البوت...")
    if q.message:
        os.environ["OO_RESTART_NOTIFY_CHAT_ID"] = str(q.message.chat_id)
        await q.message.reply_text(
            "🔄 جاري إعادة تشغيل البوت. سأرسل لك رسالة بعد عودته للعمل."
        )
    try:
        await asyncio.wait_for(bridge_manager.close_all(), timeout=4)
    except Exception as close_exc:
        log.error("تعذر إغلاق جسر واتساب قبل إعادة التشغيل: %s", close_exc)
    await asyncio.sleep(0.2)
    try:
        restart_running_process()
    except Exception as exc:
        os.environ.pop("OO_RESTART_NOTIFY_CHAT_ID", None)
        if q.message:
            await q.message.reply_text(f"❌ تعذر إعادة تشغيل البوت: {exc}")


async def cancel_bulk(update: Update, context: ContextTypes.DEFAULT_TYPE):
    q = update.callback_query
    await q.answer("تم إلغاء الفحص")
    owner_id = update.effective_user.id
    queues = context.application.bot_data.setdefault("manual_queues", {})
    qdata = queues.get(owner_id)
    if qdata:
        await stop_active_scan(context, owner_id, qdata)
    for key in ("bulk_usernames", "bulk_slots", "bulk_slot", "flow"):
        context.user_data.pop(key, None)
    await q.edit_message_text("تم إلغاء قائمة اليوزرات.", reply_markup=home_keyboard())


def quoted_bold_lines(lines):
    """Render each line as its own bold Telegram blockquote."""
    return "\n".join(
        f"<blockquote><b>{html.escape(str(line))}</b></blockquote>"
        for line in lines
    )


def queue_status_text(qdata):
    total = len(qdata.get("usernames") or [])
    state = "متوقف مؤقتاً ⏸" if qdata.get("paused") else "نشط 🟢"
    current_slots = qdata.get("current_slots") or qdata.get("slots") or []
    slots_label = "، ".join(str(slot) for slot in current_slots) or "—"
    current_usernames = qdata.get("current_usernames") or []
    usernames_label = "، ".join("@" + str(name).lstrip("@") for name in current_usernames) or "—"
    return quoted_bold_lines([
        f"📂 عدد الملف المستلم : {total}",
        f"👤 بدأ على حساب رقم : {slots_label}",
        f"♾ حالة الفحص : {state}",
        f"↪️ تحت الفحص : {usernames_label}",
        f"🔎 تم الفحص : {qdata.get('checked', 0)}",
    ])


def queue_control_keyboard(qdata):
    return InlineKeyboardMarkup([
        [styled_button("⏸ تعطيل الفحص" if not qdata["paused"] else "▶️ تفعيل الفحص", callback_data="queue_pause")],
        [styled_button("➕ إضافة حساب آخر للفحص", callback_data="queue_add_accounts")],
        [styled_button("⏹ إيقاف الفحص نهائياً", callback_data="queue_stop")],
    ])


async def render_auto_queue(app, chat_id, message_id, owner_id, note=None):
    # Keep the current scan message independent from the main menu and account picker.
    queues = app.bot_data.setdefault("manual_queues", {})
    qdata = queues.get(owner_id)
    if not qdata:
        return
    message_id = qdata.get("message_id", message_id)
    chat_id = qdata.get("chat_id", chat_id)
    if message_id is None:
        return
    text = queue_status_text(qdata)
    markup = queue_control_keyboard(qdata)
    try:
        await app.bot.edit_message_text(chat_id=chat_id, message_id=message_id, text=text, parse_mode="HTML", reply_markup=markup)
    except Exception as exc:
        if "message is not modified" not in str(exc).lower():
            log.warning("تعذر تحديث حالة الفحص: %s", exc)


async def queue_home(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Show the main menu in a separate message while the scan keeps running."""
    q = update.callback_query
    await q.answer()
    context.user_data.clear()
    await q.message.reply_text(HOME_TEXT, parse_mode="HTML", reply_markup=home_keyboard())


async def render_queue_add_choice(message, context, owner_id):
    queues = context.application.bot_data.setdefault("manual_queues", {})
    qdata = queues.get(owner_id)
    if not qdata or qdata.get("cancelled"):
        await message.edit_text("لا توجد عملية فحص نشطة حالياً.", reply_markup=home_keyboard())
        return
    accounts = load_accounts(owner_id)
    existing = set(str(x) for x in qdata.get("slots", []))
    selected = set(str(x) for x in context.user_data.get("queue_add_selected_slots", []))
    rows = []
    for slot, item in sorted(accounts.items(), key=lambda pair: int(pair[0])):
        if slot in existing:
            label = "✅ مضاف بالفعل للفحص"
            callback = f"queue_add_existing:{slot}"
        else:
            mark = "✅" if slot in selected else "▫️"
            uname = account_username(item)
            state = "تعذر التحقق" if item.get("username_lookup_status") == "error" else ("عليه يوزر" if uname else "بدون يوزر")
            label = f"{mark} حساب {slot} — {state}"
            callback = f"queue_add_toggle:{slot}"
        rows.append([styled_button(label, callback_data=callback)])
    rows.append([styled_button("➕ تحديد كل الحسابات الفارغة", callback_data="queue_add_all")])
    rows.append([styled_button("✅ إضافة الحسابات المحددة للفحص", callback_data="queue_add_confirm")])
    rows.append([styled_button("⬅️ رجوع لعملية الفحص", callback_data="queue_add_back")])
    await message.edit_text(
        "اختر حسابات إضافية لإدخالها في عملية الفحص الحالية.\n"
        "الحسابات المضافة بالفعل لا يمكن تحديدها مرة أخرى، والفحص الحالي سيستمر أثناء الاختيار.\n\n"
        f"الحسابات الحالية في الفحص: {len(existing)}\n"
        f"الحسابات الإضافية المحددة: {len(selected)}",
        reply_markup=InlineKeyboardMarkup(rows),
    )


async def queue_add_accounts(update: Update, context: ContextTypes.DEFAULT_TYPE):
    q = update.callback_query
    owner_id = update.effective_user.id
    qdata = context.application.bot_data.setdefault("manual_queues", {}).get(owner_id)
    if not qdata or qdata.get("cancelled"):
        await q.answer("لا توجد عملية فحص نشطة حالياً.", show_alert=True)
        return
    await q.answer()
    context.user_data["queue_add_selected_slots"] = []
    picker = await q.message.reply_text("⏳ جاري فتح اختيار الحسابات الإضافية...")
    await render_queue_add_choice(picker, context, owner_id)


async def queue_add_toggle(update: Update, context: ContextTypes.DEFAULT_TYPE):
    q = update.callback_query
    owner_id = update.effective_user.id
    qdata = context.application.bot_data.setdefault("manual_queues", {}).get(owner_id)
    if not qdata or qdata.get("cancelled"):
        await q.answer("انتهت عملية الفحص.", show_alert=True)
        return
    slot = q.data.split(":", 1)[1]
    accounts = load_accounts(owner_id)
    if slot not in accounts or slot in set(str(x) for x in qdata.get("slots", [])):
        await q.answer("هذا الحساب غير متاح للإضافة.", show_alert=True)
        return
    selected = set(str(x) for x in context.user_data.get("queue_add_selected_slots", []))
    if slot in selected:
        selected.remove(slot)
    else:
        selected.add(slot)
    context.user_data["queue_add_selected_slots"] = sorted(selected, key=int)
    await q.answer()
    await render_queue_add_choice(q.message, context, owner_id)


async def queue_add_existing(update: Update, context: ContextTypes.DEFAULT_TYPE):
    await update.callback_query.answer("هذا الحساب مضاف بالفعل إلى عملية الفحص.", show_alert=True)


async def queue_add_all(update: Update, context: ContextTypes.DEFAULT_TYPE):
    q = update.callback_query
    owner_id = update.effective_user.id
    qdata = context.application.bot_data.setdefault("manual_queues", {}).get(owner_id)
    if not qdata or qdata.get("cancelled"):
        await q.answer("انتهت عملية الفحص.", show_alert=True)
        return
    accounts = load_accounts(owner_id)
    existing = set(str(x) for x in qdata.get("slots", []))
    selected = [
        slot for slot, item in sorted(accounts.items(), key=lambda pair: int(pair[0]))
        if slot not in existing and not account_has_username_or_unverified(item)
    ]
    context.user_data["queue_add_selected_slots"] = selected
    await q.answer(f"تم تحديد {len(selected)} حسابات إضافية.")
    await render_queue_add_choice(q.message, context, owner_id)


async def queue_add_confirm(update: Update, context: ContextTypes.DEFAULT_TYPE):
    q = update.callback_query
    owner_id = update.effective_user.id
    queues = context.application.bot_data.setdefault("manual_queues", {})
    qdata = queues.get(owner_id)
    if not qdata or qdata.get("cancelled"):
        await q.answer("انتهت عملية الفحص.", show_alert=True)
        return
    selected = [str(x) for x in context.user_data.get("queue_add_selected_slots", [])]
    accounts = load_accounts(owner_id)
    existing = set(str(x) for x in qdata.get("slots", []))
    selected = [slot for slot in selected if slot in accounts and slot not in existing]
    if not selected:
        await q.answer("حدد حساباً إضافياً واحداً على الأقل.", show_alert=True)
        return
    await q.answer("جاري تجهيز الحسابات الإضافية...")
    await q.edit_message_text("⏳ جاري التأكد من اتصال حسابات واتساب الإضافية...")

    async def prepare_and_add():
        semaphore = asyncio.Semaphore(4)
        session_by_slot = {
            slot: whatsapp_session_slot(owner_id, slot, accounts[slot]) for slot in selected
        }
        qdata["pending_add_bridge_slots"] = list(session_by_slot.values())

        async def prepare_one(slot):
            async with semaphore:
                item = accounts[slot]
                if account_has_username_or_unverified(item):
                    return slot, session_by_slot[slot], False, "الحساب عليه يوزر أو تعذر التحقق من حالته."
                try:
                    result = await bridge_manager.for_user(owner_id).request(
                        "status", slot=session_by_slot[slot], skipUsernameLookup=True
                    )
                    if not result.get("registered") or not result.get("connected"):
                        return slot, session_by_slot[slot], False, str(result.get("error") or "الحساب غير متصل أو لم يكمل الاقتران.")
                    return slot, session_by_slot[slot], True, ""
                except Exception as exc:
                    return slot, session_by_slot[slot], False, str(exc)

        try:
            prepared = await asyncio.gather(*(prepare_one(slot) for slot in selected))
        finally:
            qdata["pending_add_bridge_slots"] = []
            if qdata.get("add_task") is asyncio.current_task():
                qdata.pop("add_task", None)

        if queues.get(owner_id) is not qdata or qdata.get("cancelled"):
            try:
                await q.edit_message_text(
                    "تم إيقاف الفحص أثناء تجهيز الحسابات الإضافية.", reply_markup=home_keyboard()
                )
            except Exception:
                pass
            return

        latest_accounts = load_accounts(owner_id)
        successful_bridge_slots = {bridge_slot for _old_slot, bridge_slot, ok, _reason in prepared if ok}
        added = [
            str(current_slot) for current_slot, current_item in latest_accounts.items()
            if whatsapp_session_slot(owner_id, str(current_slot), current_item) in successful_bridge_slots
        ]
        failed = [
            (old_slot, reason) for old_slot, bridge_slot, ok, reason in prepared
            if not ok and any(
                whatsapp_session_slot(owner_id, str(current_slot), current_item) == bridge_slot
                for current_slot, current_item in latest_accounts.items()
            )
        ]
        for slot in added:
            for key in ("slots", "selected_slots", "active_slots"):
                values = qdata.setdefault(key, [])
                if slot not in values:
                    values.append(slot)
        qdata["slots"] = sorted(set(qdata["slots"]), key=int)
        qdata["selected_slots"] = sorted(set(qdata["selected_slots"]), key=int)
        qdata["active_slots"] = sorted(set(qdata["active_slots"]), key=int)

        old_message_id = qdata.get("message_id")
        qdata["chat_id"] = q.message.chat_id
        qdata["message_id"] = q.message.message_id
        context.user_data.pop("queue_add_selected_slots", None)
        context.user_data.pop("bulk_add_to_active_scan", None)
        if old_message_id and old_message_id != q.message.message_id:
            try:
                await context.bot.edit_message_text(
                    chat_id=q.message.chat_id, message_id=old_message_id,
                    text="📌 تمت متابعة عملية الفحص من الرسالة الأحدث بالأسفل.",
                )
            except Exception:
                pass
        note = f"✅ تمت إضافة {len(added)} حسابات إلى الفحص الحالي." if added else "لم تتم إضافة أي حساب جديد."
        if failed:
            note += "\n\n" + "\n".join(
                f"الحساب {slot}: {reason[:120]}" for slot, reason in failed[:5]
            )
        await render_auto_queue(context.application, q.message.chat_id, q.message.message_id, owner_id)
        try:
            await q.edit_message_text(
                queue_status_text(qdata) + "\n\n" + html.escape(note),
                parse_mode="HTML", reply_markup=queue_control_keyboard(qdata),
            )
        except Exception:
            pass

    task = context.application.create_task(
        prepare_and_add(), update=update, name=f"queue-add-accounts-{owner_id}"
    )
    qdata["add_task"] = task


async def queue_add_back(update: Update, context: ContextTypes.DEFAULT_TYPE):
    q = update.callback_query
    owner_id = update.effective_user.id
    qdata = context.application.bot_data.setdefault("manual_queues", {}).get(owner_id)
    if not qdata or qdata.get("cancelled"):
        await q.answer("انتهت عملية الفحص.", show_alert=True)
        return
    await q.answer()
    old_message_id = qdata.get("message_id")
    qdata["chat_id"] = q.message.chat_id
    qdata["message_id"] = q.message.message_id
    context.user_data.pop("queue_add_selected_slots", None)
    if old_message_id and old_message_id != q.message.message_id:
        try:
            await context.bot.edit_message_text(
                chat_id=q.message.chat_id, message_id=old_message_id,
                text="📌 تمت متابعة عملية الفحص من الرسالة الأحدث بالأسفل.",
            )
        except Exception:
            pass
    await render_auto_queue(context.application, q.message.chat_id, q.message.message_id, owner_id)


async def stop_active_scan(context, owner_id, qdata=None):
    queues = context.application.bot_data.setdefault("manual_queues", {})
    qdata = qdata or queues.get(owner_id)
    if not qdata:
        return
    qdata["cancelled"] = True
    decision = qdata.get("decision")
    if decision and not decision.done():
        decision.set_result("cancel")
    # Take an immutable snapshot before task cancellation/finally blocks clear picker state.
    accounts = load_accounts(owner_id)
    bridge_slots = [
        whatsapp_session_slot(owner_id, slot, accounts[slot])
        for slot in qdata.get("slots", []) if slot in accounts
    ]
    bridge_slots.extend(str(slot) for slot in qdata.get("pending_add_bridge_slots", []))
    bridge_slots = list(dict.fromkeys(bridge_slots))
    if queues.get(owner_id) is qdata:
        queues.pop(owner_id, None)
    tasks = [qdata.get("task"), qdata.get("add_task")]
    tasks = [task for task in tasks if task and not task.done() and task is not asyncio.current_task()]
    for task in tasks:
        task.cancel()
    if tasks:
        try:
            await asyncio.wait_for(asyncio.gather(*tasks, return_exceptions=True), timeout=2)
        except asyncio.TimeoutError:
            pass
    owner_bridge = bridge_manager.for_user(owner_id)
    if owner_bridge.proc and owner_bridge.proc.returncode is None and bridge_slots:
        try:
            await asyncio.wait_for(owner_bridge.cancel_slots(bridge_slots), timeout=8)
        except asyncio.TimeoutError:
            log.warning("انتهت مهلة إيقاف طلبات الجسر للحسابات %s", bridge_slots)


async def queue_stop(update: Update, context: ContextTypes.DEFAULT_TYPE):
    q = update.callback_query
    owner_id = update.effective_user.id
    qdata = context.application.bot_data.setdefault("manual_queues", {}).get(owner_id)
    if not qdata:
        await q.answer("لا توجد عملية فحص نشطة.", show_alert=True)
        return
    await q.answer("جاري إيقاف الفحص وكل عملياته...")
    await stop_active_scan(context, owner_id, qdata)
    context.user_data.pop("queue_add_selected_slots", None)
    await q.edit_message_text(
        "✅ تم إيقاف الفحص نهائياً وإلغاء العمليات النشطة.",
        reply_markup=home_keyboard(),
    )


async def wait_if_paused(qdata, owner_id=None):
    while qdata.get("paused") and not qdata.get("cancelled"):
        if owner_id is not None and not user_id_is_allowed(owner_id):
            qdata["cancelled"] = True
            return
        await asyncio.sleep(0.5)


def is_whatsapp_connection_error(reason: str) -> bool:
    low = str(reason or "").lower()
    return any(term in low for term in (
        "الحساب غير متصل", "لم يكمل الاقتران", "connection=open", "websocket",
        "socket closed", "connection closed", "connection is closed",
        "توقف اتصال جسر واتساب", "جسر واتساب غير شغال", "انقطع اتصال",
        "لم يصل إلى", "timed out waiting for connection", "connection timeout",
    ))


async def automatic_scan_worker(app, owner_id, chat_id, message_id):
    """Scan one distinct TXT username per active account concurrently in each round."""
    queues = app.bot_data.setdefault("manual_queues", {})
    qdata = queues.get(owner_id)
    if not qdata:
        return

    async def stop_for_subscription(message):
        qdata["cancelled"] = True
        queues.pop(owner_id, None)
        await app.bot.send_message(chat_id=chat_id, text=message)

    async def wait_for_rate_limit(message):
        qdata["paused"] = True
        await render_auto_queue(app, chat_id, message_id, owner_id, message)
        for _ in range(300):
            if qdata.get("cancelled") or queues.get(owner_id) is not qdata:
                return False
            if not user_id_is_allowed(owner_id):
                await stop_for_subscription("⛔ انتهى اشتراكك أثناء انتظار واتساب؛ تم إيقاف الفحص. بيانات حساباتك محفوظة.")
                return False
            await asyncio.sleep(1)
        qdata["paused"] = False
        return True

    progress_update_lock = asyncio.Lock()

    async def record_checked():
        async with progress_update_lock:
            qdata["checked"] += 1
            if qdata["checked"] % 50 == 0:
                await render_auto_queue(app, chat_id, message_id, owner_id)

    async def check_and_save(slot, username, bridge_slot):
        """Return True when this account successfully receives a username."""
        while True:
            if qdata.get("cancelled") or queues.get(owner_id) is not qdata:
                return False
            if not user_id_is_allowed(owner_id):
                await stop_for_subscription("⛔ انتهى اشتراكك؛ تم إيقاف الفحص وكل العمليات. بيانات حساباتك محفوظة، ويمكنك استكمال الاستخدام بعد تجديد الاشتراك.")
                return False
            await wait_if_paused(qdata, owner_id)
            if qdata.get("cancelled") or queues.get(owner_id) is not qdata:
                return False
            try:
                result = await bridge_manager.for_user(owner_id).request("check_username", slot=bridge_slot, username=username)
            except Exception as exc:
                reason = str(exc)
                low = reason.lower()
                limited = any(term in low for term in (
                    "try again later", "rate limit", "rate-limit", "rate_limit",
                    "429", "too many", "temporarily limited", "spam"
                ))
                if limited:
                    if not await wait_for_rate_limit("واتساب طلب الانتظار؛ ستتم إعادة نفس اليوزر بعد 5 دقائق."):
                        return False
                    continue
                latest_accounts = load_accounts(owner_id)
                if not any(
                    whatsapp_session_slot(owner_id, str(saved_slot), saved_item) == bridge_slot
                    for saved_slot, saved_item in latest_accounts.items()
                ):
                    await record_checked()
                    qdata["skipped"] += 1
                    return False
                if is_whatsapp_connection_error(reason):
                    raise RuntimeError(
                        f"انقطع اتصال حساب واتساب {slot} أثناء فحص اليوزر @{username}. "
                        f"أعد التحقق من اتصال الحساب ثم أعد الفحص. التفاصيل: {reason[:250]}"
                    )
                await record_checked()
                qdata["skipped"] += 1
                qdata["last_error"] = reason[:180]
                return False

            await record_checked()
            if not result.get("available"):
                qdata["skipped"] += 1
                return False

            if not user_id_is_allowed(owner_id):
                await stop_for_subscription("⛔ انتهى اشتراكك قبل حفظ اليوزر. بيانات حساباتك محفوظة.")
                return False

            while True:
                try:
                    saved = await bridge_manager.for_user(owner_id).request("set_username", slot=bridge_slot, username=username)
                    actual = str(saved.get("username") or username).strip().lstrip("@")
                    latest = load_accounts(owner_id)
                    target_slot = next((
                        str(saved_slot) for saved_slot, saved_item in latest.items()
                        if whatsapp_session_slot(owner_id, str(saved_slot), saved_item) == bridge_slot
                    ), None)
                    if target_slot is None:
                        # The account may have been deleted while this request was in flight.
                        raise RuntimeError("الحساب لم يعد موجوداً في قائمة البوت.")
                    latest[target_slot]["username"] = actual
                    latest[target_slot]["username_lookup_status"] = "ok"
                    latest[target_slot].pop("username_lookup_error", None)
                    save_accounts(latest, owner_id)
                    qdata["saved"] += 1
                    return True
                except Exception as exc:
                    reason = str(exc)
                    low = reason.lower()
                    limited = any(term in low for term in (
                        "try again later", "rate limit", "rate-limit", "rate_limit",
                        "429", "too many", "temporarily limited", "spam"
                    ))
                    if limited:
                        if not await wait_for_rate_limit("واتساب قيّد تعيين اليوزر مؤقتاً؛ إعادة المحاولة بعد 5 دقائق."):
                            return False
                        continue
                    latest_accounts = load_accounts(owner_id)
                    if not any(
                        whatsapp_session_slot(owner_id, str(saved_slot), saved_item) == bridge_slot
                        for saved_slot, saved_item in latest_accounts.items()
                    ):
                        qdata["skipped"] += 1
                        return False
                    if is_whatsapp_connection_error(reason):
                        raise RuntimeError(
                            f"انقطع اتصال حساب واتساب {slot} أثناء حفظ اليوزر @{username}. "
                            f"لم يتم تأكيد الحفظ. التفاصيل: {reason[:250]}"
                        )
                    qdata["skipped"] += 1
                    qdata["last_error"] = reason[:180]
                    return False

    try:
        selected_slots = [str(x) for x in (qdata.get("slots") or [qdata.get("slot")]) if x]
        accounts = load_accounts(owner_id)
        selected_slots = [slot for slot in selected_slots if slot in accounts]
        slots = list(selected_slots)
        if not qdata.get("auto_mode"):
            # Keep the existing non-automatic behavior: use only the first selected account.
            slots = slots[:1]
        if not slots:
            qdata["skipped_accounts"] += 1
            queues.pop(owner_id, None)
            await app.bot.edit_message_text(
                chat_id=chat_id, message_id=message_id,
                text="لم يتم العثور على حسابات صالحة للفحص.", reply_markup=home_keyboard()
            )
            return

        active_slots = []
        for slot in slots:
            item = accounts[slot]
            if qdata.get("auto_mode") and account_has_username_or_unverified(item):
                qdata["skipped_accounts"] += 1
                continue
            active_slots.append(slot)
        if not active_slots:
            queues.pop(owner_id, None)
            await app.bot.edit_message_text(
                chat_id=chat_id, message_id=message_id,
                text="كل الحسابات المحددة عليها يوزرات بالفعل؛ لا يوجد حساب يحتاج إلى فحص.",
                reply_markup=home_keyboard(),
            )
            return
        qdata["selected_slots"] = list(slots)
        qdata["active_slots"] = list(active_slots)

        # Connect all selected accounts concurrently before consuming any TXT usernames.
        qdata["current_slot"] = "، ".join(active_slots)
        qdata["current_slots"] = list(active_slots)
        qdata["current_usernames"] = []
        await render_auto_queue(
            app, chat_id, message_id, owner_id,
            note=f"جاري تجهيز اتصال {len(active_slots)} حسابات بالتوازي..."
        )

        async def connect_one(slot):
            session = whatsapp_session_slot(owner_id, slot, accounts[slot])
            try:
                connection = await bridge_manager.for_user(owner_id).request("status", slot=session, skipUsernameLookup=True)
            except Exception as exc:
                latest = load_accounts(owner_id)
                if not any(
                    whatsapp_session_slot(owner_id, str(saved_slot), saved_item) == session
                    for saved_slot, saved_item in latest.items()
                ):
                    return session, None
                raise RuntimeError(f"تعذر الاتصال بالحساب {slot}: {exc}") from exc
            if not connection.get("registered"):
                error = f"الحساب {slot} لم يكمل الاقتران. افتح تفاصيله واضغط زر «تحديث الاقتران والبيانات» أولاً."
                latest = load_accounts(owner_id)
                if not any(whatsapp_session_slot(owner_id, str(k), v) == session for k, v in latest.items()):
                    return session, None
                raise RuntimeError(error)
            if not connection.get("connected"):
                latest = load_accounts(owner_id)
                if not any(whatsapp_session_slot(owner_id, str(k), v) == session for k, v in latest.items()):
                    return session, None
                detail = connection.get("error") or "اتصال واتساب لم يكتمل بعد."
                raise RuntimeError(f"الحساب {slot} مقترن لكن غير متصل: {detail}")
            return session, True

        connection_results = await asyncio.gather(
            *(connect_one(slot) for slot in active_slots), return_exceptions=True
        )
        for result in connection_results:
            if isinstance(result, BaseException):
                raise result
        qdata["index"] = 0
        await render_auto_queue(
            app, chat_id, message_id, owner_id,
            note=f"✅ تم تجهيز {len(active_slots)} حسابات. سيُفحص يوزر مختلف على كل حساب في نفس الدفعة."
        )

        while qdata["index"] < len(qdata["usernames"]):
            if qdata.get("cancelled") or queues.get(owner_id) is not qdata:
                return
            # Reload the visible account map every round so additions/deletions during
            # a running scan take effect without restarting the TXT file.
            latest_accounts = load_accounts(owner_id)
            active_slots = [
                str(slot) for slot in qdata.get("active_slots", active_slots)
                if str(slot) in latest_accounts and not account_has_username_or_unverified(latest_accounts[str(slot)])
            ]
            qdata["active_slots"] = list(active_slots)
            if not active_slots:
                break
            if not user_id_is_allowed(owner_id):
                await stop_for_subscription("⛔ انتهى اشتراكك؛ تم إيقاف الفحص وكل العمليات. بيانات حساباتك محفوظة، ويمكنك استكمال الاستخدام بعد تجديد الاشتراك.")
                return
            await wait_if_paused(qdata, owner_id)
            if qdata.get("cancelled") or queues.get(owner_id) is not qdata:
                return

            # Take a fresh snapshot immediately before dispatch so a concurrent
            # deletion/renumbering cannot target the wrong account.
            if qdata.get("cancelled") or queues.get(owner_id) is not qdata:
                return
            batch_accounts = load_accounts(owner_id)
            active_slots = [
                str(slot) for slot in qdata.get("active_slots", active_slots)
                if str(slot) in batch_accounts
                and not account_has_username_or_unverified(batch_accounts[str(slot)])
            ]
            qdata["active_slots"] = list(active_slots)
            if not active_slots:
                break
            batch_start_index = qdata["index"]
            batch = qdata["usernames"][batch_start_index:batch_start_index + len(active_slots)]
            assignments = [
                (slot, username, whatsapp_session_slot(owner_id, slot, batch_accounts[slot]))
                for slot, username in zip(active_slots, batch)
            ]
            if not assignments:
                break
            qdata["current_slot"] = "، ".join(slot for slot, _username, _bridge_slot in assignments)
            qdata["current_slots"] = [slot for slot, _username, _bridge_slot in assignments]
            qdata["current_usernames"] = [username for _slot, username, _bridge_slot in assignments]
            results = await asyncio.gather(*(
                check_and_save(slot, username, bridge_slot)
                for slot, username, bridge_slot in assignments
            ))
            qdata["index"] += len(batch)

            newly_filled = []
            for assignment_index, ((slot, username, bridge_slot), saved_ok) in enumerate(zip(assignments, results)):
                if saved_ok:
                    latest_accounts = load_accounts(owner_id)
                    display_slot = next((
                        str(saved_slot) for saved_slot, saved_item in latest_accounts.items()
                        if whatsapp_session_slot(owner_id, str(saved_slot), saved_item) == bridge_slot
                    ), str(slot))
                    newly_filled.append(display_slot)
                    qdata.setdefault("catch_positions", []).append(batch_start_index + assignment_index + 1)
                    # احتفظ ببيانات رسالة الصيد حتى يعود المستخدم إليها بعد عرض الحسابات.
                    token = os.urandom(4).hex()
                    notice_text = (
                        f"<blockquote><b>✅ صيد اليوزر [ @{html.escape(username)} ]</b></blockquote>\n"
                        f"<blockquote><b>👥 الحساب رقم : {html.escape(display_slot)}</b></blockquote>\n"
                        "<blockquote><b>⏹ تم إيقاف الفحص على هذا الرقم</b></blockquote>"
                    )
                    notices = app.bot_data.setdefault("caught_notices", {})
                    notices[token] = {
                        "owner_id": int(owner_id),
                        "slot": str(display_slot),
                        "username": str(username),
                        "text": notice_text,
                    }
                    # احتفظ بعدد محدود من الرسائل حتى لا يتضخم bot_data مع الوقت.
                    while len(notices) > 200:
                        notices.pop(next(iter(notices)))
                    await app.bot.send_message(
                        chat_id=chat_id,
                        text=notice_text,
                        parse_mode="HTML",
                        reply_markup=InlineKeyboardMarkup([[
                            styled_button("📱 عرض الحسابات", callback_data=f"caught_accounts:{token}:0")
                        ]]),
                    )
            latest_accounts = load_accounts(owner_id)
            active_slots = [
                str(slot) for slot in qdata.get("active_slots", active_slots)
                if str(slot) in latest_accounts and not account_has_username_or_unverified(latest_accounts[str(slot)])
            ]
            qdata["active_slots"] = list(active_slots)
            qdata["current_slots"] = list(active_slots)
            qdata["current_usernames"] = []

            if qdata["index"] < len(qdata["usernames"]) and active_slots:
                await asyncio.sleep(BULK_DELAY_SECONDS)

        message_id = qdata.get("message_id", message_id)
        chat_id = qdata.get("chat_id", chat_id)
        queues.pop(owner_id, None)
        catch_positions = qdata.get("catch_positions") or []
        catch_label = "، ".join(str(position) for position in catch_positions) or "لم يتم صيد أي يوزر"
        final = quoted_bold_lines([
            "🏁 انتهاء الفحص بنجاح.",
            f"👥 عدد الحسابات المحدده : {len(qdata.get('selected_slots', selected_slots))}",
            f"🔎 الصيد عند اليوزر رقم : {catch_label}",
            f"⏭ الحسابات المتخطاة : {qdata['skipped_accounts']}",
            f"↪️ اليوزرات غير المتاحة/المتخطاة : {qdata['skipped']}",
        ])
        try:
            await app.bot.edit_message_text(
                chat_id=chat_id, message_id=message_id, text=final,
                parse_mode="HTML", reply_markup=home_keyboard(),
            )
        except Exception as exc:
            log.warning("تعذر تحويل رسالة حالة الفحص إلى الملخص النهائي: %s", exc)
            # لا نرسل رسالة نهائية منفصلة إلا إذا تعذر تعديل الرسالة الأصلية.
            await app.bot.send_message(
                chat_id=chat_id, text=final, parse_mode="HTML", reply_markup=home_keyboard()
            )
    except asyncio.CancelledError:
        raise
    except Exception as exc:
        log.exception("تعطل الفحص التلقائي متعدد الحسابات")
        message_id = qdata.get("message_id", message_id)
        chat_id = qdata.get("chat_id", chat_id)
        queues.pop(owner_id, None)
        await app.bot.send_message(
            chat_id=chat_id,
            text=("❌ توقف الفحص بسبب خطأ أثناء الاتصال بالحساب أو فحص اليوزر.\n"
                  f"السبب: {html.escape(str(exc)[:700])}"),
            reply_markup=home_keyboard(), parse_mode="HTML",
        )


async def caught_accounts_view(update: Update, context: ContextTypes.DEFAULT_TYPE):
    q = update.callback_query
    parts = q.data.split(":")
    token = parts[1] if len(parts) > 1 else ""
    try:
        page = max(0, int(parts[2])) if len(parts) > 2 else 0
    except ValueError:
        page = 0
    notice = context.application.bot_data.get("caught_notices", {}).get(token)
    if not notice or int(notice.get("owner_id", 0)) != int(update.effective_user.id):
        await q.answer("انتهت صلاحية هذه الرسالة. ابدأ فحصاً جديداً.", show_alert=True)
        return
    await q.answer()

    accounts = load_accounts(update.effective_user.id)
    ordered = sorted(accounts.items(), key=lambda item: int(item[0]))
    page_size = 6
    pages = max(1, (len(ordered) + page_size - 1) // page_size)
    page = min(page, pages - 1)
    subset = ordered[page * page_size:(page + 1) * page_size]
    lines = ["<b>📱 الحسابات واليوزرات المحفوظة</b>", ""]
    for slot, item in subset:
        username = account_username_label(item)
        if str(slot) == str(notice.get("slot")):
            username = "@" + str(notice.get("username", "")).lstrip("@")
        lines.append(
            f"<blockquote><b>👥 الحساب رقم : {html.escape(str(slot))} — "
            f"{html.escape(str(username))}</b></blockquote>"
        )
    if not subset:
        lines.append("<blockquote><b>لا توجد حسابات محفوظة.</b></blockquote>")

    rows = []
    nav = []
    if page > 0:
        nav.append(styled_button("⬅️ السابق", callback_data=f"caught_accounts:{token}:{page - 1}"))
    if page + 1 < pages:
        nav.append(styled_button("التالي ➡️", callback_data=f"caught_accounts:{token}:{page + 1}"))
    if nav:
        rows.append(nav)
    rows.append([styled_button("⬅️ رجوع", callback_data=f"caught_back:{token}")])
    await q.edit_message_text(
        "\n".join(lines), parse_mode="HTML", reply_markup=InlineKeyboardMarkup(rows)
    )


async def caught_notice_back(update: Update, context: ContextTypes.DEFAULT_TYPE):
    q = update.callback_query
    parts = q.data.split(":")
    token = parts[1] if len(parts) > 1 else ""
    notice = context.application.bot_data.get("caught_notices", {}).get(token)
    if not notice or int(notice.get("owner_id", 0)) != int(update.effective_user.id):
        await q.answer("انتهت صلاحية هذه الرسالة. ابدأ فحصاً جديداً.", show_alert=True)
        return
    await q.answer()
    await q.edit_message_text(
        notice["text"], parse_mode="HTML",
        reply_markup=InlineKeyboardMarkup([[
            styled_button("📱 عرض الحسابات", callback_data=f"caught_accounts:{token}:0")
        ]]),
    )


@subscription_required
async def queue_pause(update: Update, context: ContextTypes.DEFAULT_TYPE):
    q = update.callback_query
    await q.answer()
    qdata = context.application.bot_data.setdefault("manual_queues", {}).get(update.effective_user.id)
    if not qdata:
        await q.edit_message_text("لا توجد قائمة نشطة.", reply_markup=home_keyboard())
        return
    qdata["paused"] = not qdata["paused"]
    await render_auto_queue(context.application, q.message.chat_id, q.message.message_id, update.effective_user.id)


@subscription_required
async def queue_decision(update: Update, context: ContextTypes.DEFAULT_TYPE):
    q = update.callback_query
    qdata = context.application.bot_data.setdefault("manual_queues", {}).get(update.effective_user.id)
    if not qdata or not qdata.get("pending_username"):
        await q.answer("لا يوجد يوزر ينتظر قرارك.", show_alert=True)
        return
    await q.answer()
    decision = q.data.split("_", 1)[1]
    future = qdata.get("decision")
    if future and not future.done():
        future.set_result("yes" if decision == "yes" else "no")
    qdata["pending_username"] = None
    await render_auto_queue(context.application, q.message.chat_id, q.message.message_id, update.effective_user.id, note="تم استلام اختيارك.")


@subscription_required
async def confirm_username(update: Update, context: ContextTypes.DEFAULT_TYPE):
    q = update.callback_query
    await q.answer()
    slot = context.user_data.get("pending_slot")
    username = context.user_data.get("pending_username")
    if not slot or not username:
        await q.edit_message_text("انتهت صلاحية الطلب. أرسل اليوزر مرة أخرى.")
        return
    owner_id = update.effective_user.id
    accounts = load_accounts(owner_id)
    if slot not in accounts:
        await q.edit_message_text("الحساب لم يعد موجودًا.")
        return
    await q.edit_message_text("⏳ جاري التحقق من اليوزر ثم محاولة تعيينه...")
    try:
        result = await bridge_manager.for_user(owner_id).request("set_username", slot=whatsapp_session_slot(owner_id, slot, accounts[slot]), username=username)
        if not user_is_allowed(update.effective_user):
            await q.edit_message_text("⛔ انتهى اشتراكك أثناء العملية؛ لم يتم حفظ اليوزر.")
            return
        actual = result.get("username") or username
        accounts[slot]["username"] = actual
        save_accounts(accounts, owner_id)
        await q.edit_message_text(
            "✅ تم تأكيد تعيين اليوزر بنجاح.\n\n"
            f"الحساب: <code>{accounts[slot]['phone']}</code>\n"
            f"اليوزر: <code>@{actual}</code>",
            parse_mode="HTML",
            reply_markup=home_keyboard(),
        )
    except Exception as exc:
        await q.edit_message_text(
            f"❌ لم يتم تأكيد الحفظ.\nالسبب: {exc}\n\n"
            "لم يعرض البوت رسالة نجاح لأن التعيين لم يتم التحقق منه.",
            reply_markup=home_keyboard(),
        )
    context.user_data.pop("pending_slot", None)
    context.user_data.pop("pending_username", None)
    context.user_data.pop("selected_slot", None)
    context.user_data.pop("flow", None)


@subscription_required
async def cancel_username(update: Update, context: ContextTypes.DEFAULT_TYPE):
    q = update.callback_query
    await q.answer("تم الإلغاء")
    for key in ("pending_slot", "pending_username", "selected_slot", "flow"):
        context.user_data.pop(key, None)
    await q.edit_message_text("تم إلغاء العملية.", reply_markup=home_keyboard())


async def return_main_menu(update: Update, context: ContextTypes.DEFAULT_TYPE):
    q = update.callback_query
    await q.answer()
    context.user_data.clear()
    await q.edit_message_text(HOME_TEXT, parse_mode="HTML", reply_markup=home_keyboard())


async def home(update: Update, context: ContextTypes.DEFAULT_TYPE):
    q = update.callback_query
    await q.answer()
    context.user_data.clear()
    if is_dev(update):
        await q.message.reply_text(
            "مرحباً بك عزيزي المطور ❤️\nإليك لوحة التحكم من الكيبورد بالأسفل.",
            reply_markup=developer_reply_keyboard()
        )
    else:
        await q.edit_message_text(HOME_TEXT, parse_mode="HTML", reply_markup=home_keyboard())


async def complete_add_account_in_background(application, message, owner_id: int, phone: str, session_slot: str, progress):
    """Finish the slow WhatsApp pairing request without blocking Telegram updates."""
    pending_adds = application.bot_data.setdefault("pending_whatsapp_adds", set())
    try:
        result = await bridge_manager.for_user(owner_id).request("add", slot=session_slot, phone=phone)
        # The TXT scanner may save usernames while pairing is in progress.
        # Reload the latest map before writing the newly paired account.
        accounts = load_accounts(owner_id)
        if len(accounts) >= MAX_ACCOUNTS:
            try:
                await bridge_manager.for_user(owner_id).request("delete", slot=session_slot)
            except Exception as cleanup_exc:
                log.warning("تعذر تنظيف جلسة الحساب الزائد %s: %s", session_slot, cleanup_exc)
            await progress.edit_text(f"وصلت للحد الأقصى وهو {MAX_ACCOUNTS} حساب؛ لم تتم إضافة الحساب الجديد.")
            return
        if any(str(item.get("phone", "")) == phone for item in accounts.values()):
            try:
                await bridge_manager.for_user(owner_id).request("delete", slot=session_slot)
            except Exception as cleanup_exc:
                log.warning("تعذر تنظيف جلسة الرقم المكرر %s: %s", session_slot, cleanup_exc)
            await progress.edit_text("هذا الرقم مضاف بالفعل؛ لم تتم إضافة نسخة مكررة.")
            return
        used = {int(x) for x in accounts if str(x).isdigit()}
        slot = str(next(i for i in range(1, MAX_ACCOUNTS + 1) if i not in used))
        if result.get("alreadyRegistered"):
            accounts[slot] = {
                "phone": phone,
                "status": "الجلسة مسجلة؛ جاري التحقق من الاتصال",
                "bridge_slot": session_slot,
            }
            save_accounts(accounts, owner_id)
            await progress.edit_text(
                f"✅ الحساب {slot} لديه جلسة واتساب مسجلة بالفعل.\n"
                "يمكنك الرجوع إلى القائمة الرئيسية من الزر بالأسفل.",
                reply_markup=InlineKeyboardMarkup([[
                    styled_button("🔙 الرجوع إلى القائمة الرئيسية", callback_data="main_home")
                ]]),
            )
            return

        accounts[slot] = {
            "phone": phone,
            "status": "بانتظار إكمال الاقتران",
            "bridge_slot": session_slot,
        }
        save_accounts(accounts, owner_id)
        await progress.edit_text(
            f"📲 كود الاقتران للحساب {slot}:\n\n<code>{html.escape(str(result['code']))}</code>\n\n"
            "افتح واتساب في الهاتف: الأجهزة المرتبطة ← ربط جهاز ← الربط برقم الهاتف، ثم أدخل الكود.\n"
            "يمكنك الرجوع إلى القائمة الرئيسية من الزر بالأسفل.",
            parse_mode="HTML",
            reply_markup=InlineKeyboardMarkup([[
                styled_button("🔙 الرجوع إلى القائمة الرئيسية", callback_data="main_home")
            ]]),
        )
    except Exception as exc:
        error_text = f"❌ تعذر طلب كود الاقتران: {html.escape(str(exc))}"
        try:
            await progress.edit_text(error_text)
        except Exception:
            try:
                await application.bot.send_message(chat_id=message.chat_id, text=error_text, parse_mode="HTML")
            except Exception as send_exc:
                log.error("تعذر إرسال نتيجة طلب الاقتران للمستخدم %s: %s", owner_id, send_exc)
    finally:
        pending_adds.discard(owner_id)


async def text_handler(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not update.message or not update.message.text:
        return
    message = update.message
    # اقرأ التدفقات قبل بوابة المستخدم العادي؛ وإلا ستُرفض رسالة رقم الهاتف
    # أو ملف TXT برسالة القائمة قبل الوصول إلى معالج التدفق.
    flow = context.user_data.get("flow")
    value = message.text.strip()
    admin_flow = context.user_data.get("admin_flow")

    if not is_dev(update):
        state = load_bot_state()
        user_input_flows = {"new_phone", "delete_phone", "username", "bulk_choose", "bulk_file"}
        # اسمح فقط بإكمال تدفق بدأه المستخدم من أزرار البوت، مع استمرار
        # تطبيق الاشتراك. لا تجعل وضع التواصل يبتلع مدخلات التدفق.
        if flow in user_input_flows:
            if not user_is_allowed(update.effective_user, state):
                context.user_data.pop("flow", None)
                await send_free_disabled(message, context)
                return
            # أكمل إلى معالج التدفق الموجود أسفل هذه الدالة.
        else:
            # السماح بالتواصل مع المطور حتى عند إغلاق الوضع المجاني.
            if state.get("contact_enabled"):
                try:
                    await forward_user_message(message, context)
                except Exception as exc:
                    log.warning("تعذر تحويل رسالة نصية للمطور: %s", exc)
                    await message.reply_text("تعذر إرسال رسالتك للمطور حالياً، حاول مرة أخرى لاحقاً.")
                return
            if not user_is_allowed(update.effective_user, state):
                await send_free_disabled(message, context)
                return
            await message.reply_text("استخدم أزرار القائمة لاختيار العملية التي تريد تنفيذها.")
            return

    # أوامر لوحة المطور العادية (ReplyKeyboard)؛ لا تظهر هذه القائمة للمستخدمين.
    if value in DEV_MENU and not flow and not admin_flow:
        action = DEV_MENU[value]
        if action == "accounts":
            accounts = load_accounts()
            if not accounts:
                await message.reply_text("لم تقم بإضافة أي حساب بعد.", reply_markup=developer_reply_keyboard())
                return
            progress = await message.reply_text("⏳ جاري الاتصال بالحسابات وقراءة اليوزرات الفعلية من واتساب...")
            await refresh_account_usernames(accounts, owner_id=update.effective_user.id)
            lines = []
            for slot, item in sorted(accounts.items(), key=lambda x: int(x[0])):
                phone = phone_spoiler_html(item.get("phone", "غير معروف"))
                uname = html.escape(account_username_label(item))
                status_text = html.escape(str(item.get("status", "غير معروف")))
                lines.append(f"الحساب {slot}: {phone} — {uname} — {status_text}")
            try:
                await progress.edit_text("✅ تم تحديث بيانات الحسابات من واتساب.")
            except Exception:
                pass
            await message.reply_text(
                "\n".join(lines),
                parse_mode="HTML",
                reply_markup=InlineKeyboardMarkup([[
                    styled_button("🔄 تحديث الاقتران والبيانات", callback_data="accounts_refresh:0")
                ]]),
            )
            return
        if action == "add":
            context.user_data["flow"] = "new_phone"
            await message.reply_text("أرسل رقم واتساب مع مفتاح الدولة، أرقام فقط وبدون + أو مسافات.\nمثال: 201001234567", reply_markup=developer_reply_keyboard())
            return
        if action == "delete":
            if not load_accounts():
                await message.reply_text("لا توجد حسابات لحذفها.", reply_markup=developer_reply_keyboard()); return
            context.user_data["flow"] = "delete_phone"
            context.user_data.pop("delete_target_slot", None)
            await message.reply_text("أرسل رقم حساب واتساب المراد حذفه مع مفتاح الدولة، بدون + أو مسافات.", reply_markup=developer_reply_keyboard())
            return
        if action == "bulk":
            accounts = load_accounts()
            if not accounts:
                await message.reply_text("لم تقم بإضافة أي حساب بعد.", reply_markup=developer_reply_keyboard()); return
            context.user_data["bulk_selected_slots"] = []
            context.user_data["bulk_auto_mode"] = True
            context.user_data["flow"] = "bulk_choose"
            accounts = load_accounts()
            rows = [
                [styled_button("➕ إضافة الكل (بدون يوزر)", callback_data="bulk_select_all")],
                [styled_button("🤖 الأوتوماتيك: مفعل ✅", callback_data="bulk_auto_toggle")],
            ]
            for slot, item in sorted(accounts.items(), key=lambda pair: int(pair[0])):
                uname = account_username(item)
                label = "تعذر التحقق" if item.get("username_lookup_status") == "error" else ("عليه يوزر" if uname else "بدون يوزر")
                rows.append([styled_button(f"▫️ حساب {slot} — {label}", callback_data=f"bulk_slot_toggle:{slot}")])
            rows.append([styled_button("📄 متابعة وإرسال TXT", callback_data="bulk_confirm_slots")])
            rows.append([styled_button("❌ إلغاء", callback_data="cancel_bulk")])
            await message.reply_text(
                "حدد الحسابات التي تريد فحصها. في وضع الأوتوماتيك تُفحص الحسابات معاً، وكل حساب يأخذ يوزراً مختلفاً في الدفعة الواحدة.",
                reply_markup=InlineKeyboardMarkup(rows)
            )
            return
        if action in ("free_on", "free_off"):
            state = load_bot_state(); state["free_disabled"] = (action == "free_on"); save_bot_state(state)
            await message.reply_text("تم تفعيل نظام الاشتراك؛ الاشتراك مطلوب الآن." if action == "free_on" else "تم تعطيل نظام الاشتراك؛ الوضع المجاني متاح للجميع.", reply_markup=developer_reply_keyboard()); return
        if action in ("contact_on", "contact_off"):
            state = load_bot_state(); state["contact_enabled"] = (action == "contact_on"); save_bot_state(state)
            await message.reply_text("تم تفعيل تحويل رسائل المستخدمين إليك." if action == "contact_on" else "تم تعطيل تحويل رسائل المستخدمين.", reply_markup=developer_reply_keyboard()); return
        if action == "sub_add":
            context.user_data["admin_flow"] = "sub_target"
            await message.reply_text("أرسل يوزر الشخص أو الآيدي الرقمي لتفعيل الاشتراك له.", reply_markup=developer_cancel_reply_keyboard()); return
        if action == "sub_remove":
            context.user_data["admin_flow"] = "unsub_target"
            await message.reply_text("أرسل يوزر الشخص أو الآيدي الرقمي لتعطيل اشتراكه.", reply_markup=developer_cancel_reply_keyboard()); return
        if action == "status":
            state = load_bot_state(); now_ts = datetime.now(timezone.utc).timestamp()
            active = sum(1 for e in state.get("subscriptions", {}).values() if _subscription_expiry(e) > now_ts)
            expired = sum(1 for e in state.get("subscriptions", {}).values() if _subscription_expiry(e) <= now_ts)
            await message.reply_text(
                f"📊 حالة البوت\nالمستخدمون: {len(state.get('users', {}))}\nالاشتراكات النشطة: {active}\nالاشتراكات المنتهية: {expired}\nنظام الاشتراك: {'مطلوب' if state.get('free_disabled') else 'مجاني'}\nالتواصل: {'مفعّل' if state.get('contact_enabled') else 'معطّل'}\nحسابات واتساب: {len(load_accounts())}",
                reply_markup=developer_reply_keyboard())
            return
        if action == "restart":
            os.environ["OO_RESTART_NOTIFY_CHAT_ID"] = str(message.chat_id)
            await message.reply_text(
                "🔄 جاري إعادة تشغيل البوت. سأرسل لك رسالة بعد عودته للعمل."
            )
            try:
                await asyncio.wait_for(bridge_manager.close_all(), timeout=4)
            except Exception as close_exc:
                log.error("تعذر إغلاق جسر واتساب قبل إعادة التشغيل: %s", close_exc)
            await asyncio.sleep(0.2)
            try:
                restart_running_process()
            except Exception as exc:
                os.environ.pop("OO_RESTART_NOTIFY_CHAT_ID", None)
                await message.reply_text(f"❌ تعذر إعادة تشغيل البوت: {exc}")
            return

    if value == "❌ إلغاء العملية" and (admin_flow or flow):
        context.user_data.clear()
        await message.reply_text("تم إلغاء العملية والعودة للوحة المطور.", reply_markup=developer_reply_keyboard())
        return

    if admin_flow == "sub_target":
        try:
            target_key, target_id = resolve_subscription_target(value, load_bot_state())
        except ValueError as exc:
            await message.reply_text(str(exc), reply_markup=developer_cancel_reply_keyboard())
            return
        context.user_data["sub_target_key"] = target_key
        context.user_data["sub_target_id"] = target_id
        context.user_data["admin_flow"] = "sub_unit"
        context.user_data["admin_flow"] = "sub_unit_text"
        await message.reply_text(
            "اختر وحدة مدة الاشتراك من الكيبورد: دقائق أو ساعات أو أيام.",
            reply_markup=ReplyKeyboardMarkup([[KeyboardButton("دقائق"), KeyboardButton("ساعات"), KeyboardButton("أيام")], [KeyboardButton("❌ إلغاء العملية")]], resize_keyboard=True, is_persistent=True),
        )
        return

    if admin_flow == "sub_unit_text":
        unit_map = {"دقائق": "minutes", "ساعات": "hours", "أيام": "days"}
        if value == "❌ إلغاء العملية":
            context.user_data.pop("admin_flow", None); context.user_data.pop("sub_target_key", None); context.user_data.pop("sub_target_id", None)
            await message.reply_text("تم إلغاء العملية.", reply_markup=developer_reply_keyboard()); return
        unit = unit_map.get(value)
        if not unit:
            await message.reply_text("اختر دقائق أو ساعات أو أيام من الكيبورد."); return
        context.user_data["sub_unit"] = unit; context.user_data["admin_flow"] = "sub_amount"
        await message.reply_text("أرسل عدد المدة بالأرقام.", reply_markup=ReplyKeyboardMarkup([[KeyboardButton("❌ إلغاء العملية")]], resize_keyboard=True, is_persistent=True)); return

    if admin_flow == "sub_amount":
        if not value.isdigit() or not (1 <= int(value) <= 100000):
            await message.reply_text("أرسل رقماً صحيحاً من 1 إلى 100000.", reply_markup=developer_cancel_reply_keyboard())
            return
        amount = int(value)
        unit = context.user_data.get("sub_unit")
        factors = {"minutes": 60, "hours": 3600, "days": 86400}
        unit_labels = {"minutes": "دقيقة", "hours": "ساعة", "days": "يوم"}
        if unit not in factors:
            context.user_data.pop("admin_flow", None)
            await message.reply_text("انتهت صلاحية العملية. ابدأ تفعيل الاشتراك من جديد.", reply_markup=developer_reply_keyboard())
            return
        target_key = context.user_data.get("sub_target_key")
        target_id = context.user_data.get("sub_target_id")
        if not target_key:
            context.user_data.pop("admin_flow", None)
            await message.reply_text("لم يتم تحديد الشخص. ابدأ من جديد.", reply_markup=developer_reply_keyboard())
            return
        now_utc = datetime.now(timezone.utc)
        expiry_utc = now_utc + timedelta(seconds=amount * factors[unit])
        now_local = now_utc.astimezone(CAIRO_TZ)
        state = load_bot_state()
        state.setdefault("subscriptions", {})[target_key] = {
            "expires_at": expiry_utc.timestamp(),
            "created_at": now_utc.timestamp(),
            "duration": amount,
            "unit": unit,
            "notice_pending": True,
        }
        save_bot_state(state)
        target_name = member_display_name(target_key, target_id, state)
        admin_notice = (
            "<b>✅ تم تفعيل اشتراك جديد</b>\n"
            f"👤 اسم المشترك: {html.escape(target_name)}\n"
            f"⏰ الوقت الآن: {format_cairo_datetime(now_local)}\n"
            f"📅 انتهاء الاشتراك: {format_cairo_datetime(expiry_utc.timestamp())}"
        )
        await message.reply_text(admin_notice, parse_mode="HTML", reply_markup=developer_reply_keyboard())
        member_notified = False
        if target_id:
            member_notice = (
                "<b>✅ تم تفعيل اشتراك لك</b>\n"
                f"<b>⏰ الوقت الآن: {format_cairo_datetime(now_local)}</b>\n"
                f"<b>📅 انتهاء الاشتراك: {format_cairo_datetime(expiry_utc.timestamp())}</b>"
            )
            try:
                await context.bot.send_message(chat_id=int(target_id), text=member_notice, parse_mode="HTML")
                member_notified = True
            except Exception as exc:
                log.info("تعذر إرسال إشعار تفعيل الاشتراك الآن؛ سيعاد عند /start: %s", exc)
        if member_notified:
            state = load_bot_state()
            if isinstance(state.get("subscriptions", {}).get(target_key), dict):
                state["subscriptions"][target_key]["notice_pending"] = False
                save_bot_state(state)
        for key in ("admin_flow", "sub_target_key", "sub_target_id", "sub_unit"):
            context.user_data.pop(key, None)
        return

    if admin_flow == "unsub_target":
        try:
            target_key, target_id = resolve_subscription_target(value, load_bot_state())
        except ValueError as exc:
            await message.reply_text(str(exc), reply_markup=developer_cancel_reply_keyboard())
            return
        state = load_bot_state()
        removed = state.setdefault("subscriptions", {}).pop(target_key, None)
        if target_id:
            user_info = state.get("users", {}).get(str(target_id), {}) or {}
            username = str(user_info.get("username") or "").strip().lstrip("@").lower()
            if username:
                state["subscriptions"].pop("username:" + username, None)
        if not removed:
            for key, entry in list(state["subscriptions"].items()):
                if key == target_key and _subscription_expiry(entry):
                    removed = state["subscriptions"].pop(key, None)
                    break
        save_bot_state(state)
        now_local = cairo_now()
        target_name = member_display_name(target_key, target_id, state)
        admin_notice = (
            "<b>✅ تم تعطيل الاشتراك</b>\n"
            f"👤 المشترك: {html.escape(target_name)}\n"
            f"⏰ التاريخ والوقت: {format_cairo_datetime(now_local)}"
        ) if removed else "لم أجد اشتراكاً محفوظاً لهذا المستخدم."
        await message.reply_text(admin_notice, parse_mode="HTML", reply_markup=ReplyKeyboardRemove())
        if removed and target_id:
            try:
                await context.bot.send_message(
                    chat_id=int(target_id),
                    text=("<b>❌ تم تعطيل اشتراكك من المطور.</b>\n"
                          f"<b>⏰ التاريخ والوقت: {format_cairo_datetime(now_local)}</b>"),
                    parse_mode="HTML",
                )
            except Exception as exc:
                log.info("تعذر إرسال إشعار تعطيل الاشتراك: %s", exc)
        for key in ("admin_flow", "sub_target_key", "sub_target_id", "sub_unit"):
            context.user_data.pop(key, None)
        return

    if flow == "bulk_file":
        await update.message.reply_text("أنا في انتظار ملف TXT كمستند. اضغط علامة المرفقات واختر الملف، ثم أرسله كملف.")
        return

    if flow == "bulk_choose":
        await update.message.reply_text("اختر الحسابات من الأزرار الظاهرة، ثم اضغط متابعة وإرسال TXT.")
        return

    if flow == "new_phone":
        phone = re.sub(r"\D", "", value)
        if not re.fullmatch(r"[1-9]\d{7,14}", phone):
            await update.message.reply_text("رقم غير صحيح. أرسله مع مفتاح الدولة، أرقام فقط.")
            return
        owner_id = update.effective_user.id
        pending_adds = context.application.bot_data.setdefault("pending_whatsapp_adds", set())
        if owner_id in pending_adds:
            context.user_data.pop("flow", None)
            await update.message.reply_text("⏳ يوجد طلب إضافة حساب قيد التنفيذ بالفعل. انتظر نتيجته قبل إرسال رقم آخر.")
            return
        accounts = load_accounts(owner_id)
        if len(accounts) >= MAX_ACCOUNTS:
            context.user_data.pop("flow", None)
            await update.message.reply_text(f"وصلت للحد الأقصى وهو {MAX_ACCOUNTS} حساب.")
            return
        if any(str(item.get("phone", "")) == phone for item in accounts.values()):
            await update.message.reply_text("هذا الرقم مضاف بالفعل.")
            return
        session_slot = allocate_bridge_slot(owner_id, accounts)
        try:
            progress = await update.message.reply_text(
                "⏳ جاري الاتصال بخوادم واتساب وتجهيز كود الاقتران...\n"
                "قد يستغرق الاتصال الأول لحظات؛ لا تغلق البوت أثناء التجهيز."
            )
        except Exception:
            raise
        pending_adds.add(owner_id)
        context.user_data.pop("flow", None)
        context.application.create_task(
            complete_add_account_in_background(
                context.application, update.message, owner_id, phone, session_slot, progress
            ),
            update=update,
            name=f"whatsapp-add-{owner_id}",
        )
        return

    if flow == "delete_phone":
        phone = re.sub(r"\D", "", value)
        if not re.fullmatch(r"[1-9]\d{7,14}", phone):
            await update.message.reply_text("رقم غير صحيح. أرسله مع مفتاح الدولة، أرقام فقط.")
            return
        owner_id = update.effective_user.id
        accounts = load_accounts(owner_id)
        target_slot = context.user_data.get("delete_target_slot")
        found = next((slot for slot, item in accounts.items()
                      if item.get("phone") == phone and (not target_slot or slot == target_slot)), None)
        if not found:
            await update.message.reply_text("لم أجد حساباً بهذا الرقم في قائمة البوت.")
            return
        await delete_account_now(update.message, context, found, owner_id)
        return

    if flow == "username":
        username = value.lstrip("@").strip().lower()
        if not re.fullmatch(r"(?=.*[a-z])[a-z0-9._]{3,35}", username):
            await update.message.reply_text(
                "صيغة اليوزر غير صحيحة. استخدم 3 إلى 35 حرفًا من a-z أو الأرقام أو النقطة أو _، "
                "ويجب أن يحتوي على حرف واحد على الأقل."
            )
            return
        slot = context.user_data.get("selected_slot")
        owner_id = update.effective_user.id
        accounts = load_accounts(owner_id)
        if slot not in accounts:
            context.user_data.pop("flow", None)
            await update.message.reply_text("الحساب المحدد غير موجود.")
            return
        phone = mask_phone(accounts[slot].get("phone", ""))
        await update.message.reply_text("⏳ جاري التحقق من اليوزر وحفظه تلقائياً...")
        try:
            saved = await bridge_manager.for_user(owner_id).request("set_username", slot=whatsapp_session_slot(owner_id, slot, accounts[slot]), username=username)
            actual = saved.get("username") or username
            latest_accounts = load_accounts(owner_id)
            if slot not in latest_accounts:
                raise RuntimeError("الحساب لم يعد موجوداً في قائمة البوت.")
            latest_accounts[slot]["username"] = actual
            save_accounts(latest_accounts, owner_id)
            await update.message.reply_text(
                f"<b>● تم حفظ اليوزر: @{html.escape(str(actual))} 🟢</b>\n"
                f"<b>● الحساب: {phone_spoiler_html(phone)}</b>\n\n"
                "⏹ تم إيقاف الفحص.",
                parse_mode="HTML",
            )
        except Exception as exc:
            await update.message.reply_text(
                f"❌ لم يتم حفظ اليوزر.\nالسبب: {html.escape(str(exc))}",
                parse_mode="HTML",
            )
        finally:
            for key in ("pending_slot", "pending_username", "selected_slot", "flow"):
                context.user_data.pop(key, None)
        return

    await update.message.reply_text("استخدم /start لعرض رسالة البداية.", reply_markup=InlineKeyboardMarkup([[developer_button()]]))


async def document_handler(update: Update, context: ContextTypes.DEFAULT_TYPE):
    message = update.message
    if not message or not message.document:
        return
    doc = message.document
    print(f"[BOT] document received; user={update.effective_user.id if update.effective_user else 'unknown'}; flow={context.user_data.get('flow')}; filename={doc.file_name or 'missing'}; size={doc.file_size or 0}", flush=True)
    # Allow an authorized user to upload the TXT while their own conversation
    # is explicitly waiting for a bulk-scan file. Do this before contact-mode
    # forwarding; otherwise the document is silently forwarded/returned and
    # never reaches the scanner parser.
    flow = context.user_data.get("flow")
    if not is_dev(update):
        state = load_bot_state()
        if not user_is_allowed(update.effective_user, state):
            await send_free_disabled(message, context)
            return
        if flow != "bulk_file":
            if state.get("contact_enabled"):
                try:
                    await forward_user_message(message, context)
                except Exception as exc:
                    log.warning("تعذر تحويل ملف من مستخدم للمطور: %s", exc)
                    await message.reply_text("تعذر إرسال الملف للمطور حالياً، حاول مرة أخرى لاحقاً.")
            else:
                await message.reply_text("ابدأ الفحص من القائمة أولاً، ثم أرسل ملف TXT.")
            return
    if flow != "bulk_file":
        await message.reply_text("ابدأ الفحص من القائمة أولاً، ثم أرسل ملف TXT.")
        return
    if not (doc.file_name or "").lower().endswith(".txt"):
        await message.reply_text("وصلني الملف، لكن اسمه لا ينتهي بـ .txt. أعد إرساله كملف TXT من فضلك.")
        return
    # تجاهل تكرار معالجة نفس رسالة تيليجرام، دون منع المستخدم من إعادة إرسال الملف برسالة جديدة.
    seen_documents = context.application.bot_data.setdefault("seen_bulk_document_messages", set())
    document_key = (message.chat_id, message.message_id)
    if document_key in seen_documents:
        log.warning("تم تجاهل نسخة مكررة من رسالة ملف TXT: chat=%s message=%s", *document_key)
        return
    seen_documents.add(document_key)
    if len(seen_documents) > 2000:
        seen_documents.clear()
        seen_documents.add(document_key)

    raw = None
    last_download_error = None
    for attempt in range(1, 4):
        try:
            tg_file = await context.bot.get_file(
                doc.file_id,
                read_timeout=180,
                write_timeout=180,
                connect_timeout=45,
                pool_timeout=180,
            )
            buf = io.BytesIO()
            await tg_file.download_to_memory(
                out=buf,
                read_timeout=240,
                write_timeout=240,
                connect_timeout=45,
                pool_timeout=180,
            )
            raw = buf.getvalue().decode("utf-8-sig")
            break
        except Exception as exc:
            last_download_error = exc
            log.warning(
                "فشلت محاولة قراءة ملف TXT (%s/3) للمستخدم %s: %s",
                attempt, update.effective_user.id if update.effective_user else "unknown", exc,
            )
            if attempt < 3:
                await asyncio.sleep(2)
    if raw is None:
        await message.reply_text(f"تعذر قراءة الملف بعد 3 محاولات: {last_download_error}")
        return
    usernames = []
    invalid = []
    for line_no, line in enumerate(raw.splitlines(), start=1):
        value = line.strip().lstrip("@").lower()
        if not value:
            continue
        if not re.fullmatch(r"(?=.*[a-z])[a-z0-9._]{3,35}", value):
            invalid.append(line_no)
        else:
            usernames.append(value)
    if invalid:
        await message.reply_text("فيه يوزرات بصيغة غير صحيحة في الأسطر: " + ", ".join(map(str, invalid[:30])))
        return
    usernames = list(dict.fromkeys(usernames))
    print(f"[BOT] TXT parsed; valid_usernames={len(usernames)}; invalid_lines={len(invalid)}", flush=True)
    owner_id = update.effective_user.id
    slots = [str(x) for x in context.user_data.get("bulk_slots", [])]
    accounts = load_accounts(owner_id)
    slots = [slot for slot in slots if slot in accounts]
    if not slots:
        context.user_data.pop("flow", None)
        await message.reply_text("لم يتم تحديد حسابات صالحة. ابدأ العملية من جديد.", reply_markup=home_keyboard())
        return
    if not usernames:
        await message.reply_text("الملف لا يحتوي على يوزرات صالحة.")
        return
    owner_id = update.effective_user.id
    queues = context.application.bot_data.setdefault("manual_queues", {})
    if owner_id in queues:
        await message.reply_text("هناك قائمة أخرى نشطة بالفعل. ألغها أولاً.")
        return
    status_chat_id = message.chat_id
    queues[owner_id] = {
        "usernames": usernames,
        "slots": slots,
        "auto_mode": bool(context.user_data.get("bulk_auto_mode", True)),
        "index": 0,
        "checked": 0,
        "saved": 0,
        "skipped": 0,
        "skipped_accounts": 0,
        "paused": False,
        "cancelled": False,
        "pending_username": None,
        "decision": None,
        "current_slot": "—",
        "current_slots": list(slots),
        "current_usernames": [],
        "selected_slots": list(slots),
        "active_slots": list(slots),
        "task": None,
        "chat_id": message.chat_id,
        "message_id": None,
        "catch_positions": [],
    }
    status_text = queue_status_text(queues[owner_id])
    status_markup = queue_control_keyboard(queues[owner_id])
    try:
        status_message = await message.reply_text(
            status_text,
            parse_mode="HTML",
            reply_markup=status_markup,
        )
    except Exception as status_error:
        # Older Telegram Bot API parsers may reject the blockquote HTML tag.
        # Retry this one status message with standard bold HTML, then plain text.
        log.warning("تعذر إرسال رسالة حالة الفحص بالتنسيق الأصلي: %s", status_error)
        print(f"[BOT] bulk status HTML send failed: {status_error}", flush=True)
        compatible_text = re.sub(r"</?blockquote>", "", status_text)
        try:
            status_message = await message.reply_text(
                compatible_text,
                parse_mode="HTML",
                reply_markup=status_markup,
            )
        except Exception as compatible_error:
            log.warning("تعذر إرسال حالة الفحص بالتنسيق المبسط: %s", compatible_error)
            print(f"[BOT] bulk status fallback failed: {compatible_error}", flush=True)
            plain_text = re.sub(r"</?b>", "", compatible_text)
            status_message = await message.reply_text(
                plain_text,
                reply_markup=status_markup,
            )
    status_message_id = status_message.message_id
    print(f"[BOT] bulk scan queued; usernames={len(usernames)}; accounts={len(slots)}", flush=True)
    queues[owner_id]["message_id"] = status_message_id
    for key in ("bulk_slots", "bulk_selected_slots", "bulk_auto_mode", "flow"):
        context.user_data.pop(key, None)
    scan_task = context.application.create_task(
        automatic_scan_worker(context.application, owner_id, status_chat_id, status_message_id),
        name=f"automatic-username-scan-{owner_id}",
    )
    queues[owner_id]["task"] = scan_task



async def ignore_non_txt_while_waiting(update: Update, context: ContextTypes.DEFAULT_TYPE):
    # أثناء انتظار ملف TXT، وضّح للمطور إذا أرسل صورة/صوتاً أو نوعاً آخر.
    if context.user_data.get("flow") == "bulk_file":
        message = update.effective_message
        if message and not message.document and not message.text:
            await message.reply_text("العملية في انتظار ملف TXT. أرسله كمستند من علامة المرفقات.")
        return
    message = update.effective_message
    if not message:
        return
    if not is_dev(update):
        state = load_bot_state()
        if state.get("contact_enabled"):
            try:
                await forward_user_message(message, context)
            except Exception as exc:
                log.warning("تعذر تحويل رسالة غير نصية للمطور: %s", exc)
                await message.reply_text("تعذر إرسال رسالتك للمطور حالياً، حاول مرة أخرى لاحقاً.")
            return
        if not user_is_allowed(update.effective_user, state):
            await send_free_disabled(message, context)


async def post_init(app: Application):
    # لا نثبت مكتبات Node ولا نشغل الجسر أثناء بدء البوت؛ يبدأ عند أول طلب واتساب.
    # هذا يجعل واجهة تيليجرام تفتح بسرعة حتى لو كان التثبيت أو الإنترنت بطيئاً.
    log.info("Bot ready. WhatsApp bridge will start lazily on first WhatsApp action.")
    restart_chat_id = os.getenv("OO_RESTART_NOTIFY_CHAT_ID", "").strip()
    if restart_chat_id:
        try:
            await app.bot.send_message(
                chat_id=int(restart_chat_id),
                text="<b>✅ تم التشغيل بنجاح</b>",
                parse_mode="HTML",
                reply_markup=developer_reply_keyboard(),
                read_timeout=60,
                write_timeout=60,
                connect_timeout=30,
                pool_timeout=60,
            )
            os.environ.pop("OO_RESTART_NOTIFY_CHAT_ID", None)
        except Exception as exc:
            log.error("تعذر إرسال إشعار نجاح إعادة التشغيل للمطور: %s", exc)


async def post_shutdown(app: Application):
    await bridge_manager.close_all()



_INSTANCE_LOCK = None

def acquire_single_instance_lock() -> None:
    """Ensure only one bot process owns this directory's Telegram polling and WA sessions."""
    global _INSTANCE_LOCK
    inherited_fd = os.getenv("OO_SINGLE_INSTANCE_LOCK_FD")
    if inherited_fd:
        try:
            fd = int(inherited_fd)
            os.fstat(fd)  # os.execv restart: reuse the inherited lock descriptor.
            _INSTANCE_LOCK = os.fdopen(fd, "a+", closefd=False)
            return
        except Exception:
            os.environ.pop("OO_SINGLE_INSTANCE_LOCK_FD", None)

    lock_path = BASE_DIR / ".oo_bot_instance.lock"
    handle = open(lock_path, "a+", encoding="utf-8")
    try:
        fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        handle.close()
        raise SystemExit(
            "يوجد تشغيل آخر للبوت من نفس المجلد بالفعل. أوقف النسخة القديمة أولاً؛ "
            "لا تشغّل نسختين لأنهما قد تتعارضان على جلسات واتساب."
        )
    os.set_inheritable(handle.fileno(), True)
    os.environ["OO_SINGLE_INSTANCE_LOCK_FD"] = str(handle.fileno())
    _INSTANCE_LOCK = handle

def main():
    acquire_single_instance_lock()
    if not BOT_TOKEN or BOT_TOKEN == "ضع_توكن_البوت_هنا":
        raise SystemExit("توكن البوت غير مضبوط. عيّن BOT_TOKEN بمتغير بيئة قبل التشغيل.")
    if not DEVELOPER_ID:
        raise SystemExit("DEVELOPER_ID غير مضبوط.")
    app = (
        Application.builder()
        .concurrent_updates(8)
        .token(BOT_TOKEN)
        .post_init(post_init)
        .post_shutdown(post_shutdown)
        .build()
    )
    app.add_handler(CommandHandler("start", start_cmd))
    app.add_handler(CallbackQueryHandler(toggle_free_mode, pattern=r"^free_(?:disable|enable)$"))
    app.add_handler(CallbackQueryHandler(admin_add_subscription_start, pattern=r"^sub_add$"))
    app.add_handler(CallbackQueryHandler(admin_remove_subscription_start, pattern=r"^sub_remove$"))
    app.add_handler(CallbackQueryHandler(admin_cancel_flow, pattern=r"^admin_cancel$"))
    app.add_handler(CallbackQueryHandler(subscription_unit_selected, pattern=r"^subunit:(?:minutes|hours|days)$"))
    app.add_handler(CallbackQueryHandler(contact_mode_toggle, pattern=r"^contact_(?:enable|disable)$"))
    app.add_handler(CallbackQueryHandler(bot_status, pattern=r"^bot_status$"))
    app.add_handler(CallbackQueryHandler(developer_update, pattern=r"^developer_update$"))
    app.add_handler(CallbackQueryHandler(accounts_refresh, pattern=r"^accounts_refresh:\d+$"))
    app.add_handler(CallbackQueryHandler(accounts_view, pattern=r"^accounts(?::\d+)?$"))
    app.add_handler(CallbackQueryHandler(add_account_start, pattern=r"^add_account$"))
    app.add_handler(CallbackQueryHandler(delete_start, pattern=r"^delete_start$"))
    app.add_handler(CallbackQueryHandler(bulk_start, pattern=r"^bulk_start$"))
    app.add_handler(CallbackQueryHandler(active_scan_confirm, pattern=r"^active_scan_confirm$"))
    app.add_handler(CallbackQueryHandler(active_scan_yes, pattern=r"^active_scan_yes$"))
    app.add_handler(CallbackQueryHandler(active_scan_no, pattern=r"^active_scan_no$"))
    app.add_handler(CallbackQueryHandler(bulk_pick_accounts, pattern=r"^bulk_pick_accounts$"))
    app.add_handler(CallbackQueryHandler(bulk_slot_toggle, pattern=r"^bulk_slot_toggle:(?:[1-9]\d{0,2}|1000)$"))
    app.add_handler(CallbackQueryHandler(bulk_select_all, pattern=r"^bulk_select_all$"))
    app.add_handler(CallbackQueryHandler(bulk_auto_toggle, pattern=r"^bulk_auto_toggle$"))
    app.add_handler(CallbackQueryHandler(bulk_confirm_slots, pattern=r"^bulk_confirm_slots$"))
    app.add_handler(CallbackQueryHandler(cancel_bulk, pattern=r"^cancel_bulk$"))
    app.add_handler(CallbackQueryHandler(cancel_delete, pattern=r"^cancel_delete$"))
    app.add_handler(CallbackQueryHandler(caught_accounts_view, pattern=r"^caught_accounts:[0-9a-f]{8}:\d+$"))
    app.add_handler(CallbackQueryHandler(caught_notice_back, pattern=r"^caught_back:[0-9a-f]{8}$"))
    app.add_handler(CallbackQueryHandler(queue_pause, pattern=r"^queue_pause$"))
    app.add_handler(CallbackQueryHandler(queue_home, pattern=r"^queue_home$"))
    app.add_handler(CallbackQueryHandler(queue_add_accounts, pattern=r"^queue_add_accounts$"))
    app.add_handler(CallbackQueryHandler(queue_add_toggle, pattern=r"^queue_add_toggle:(?:[1-9]\d{0,2}|1000)$"))
    app.add_handler(CallbackQueryHandler(queue_add_existing, pattern=r"^queue_add_existing:(?:[1-9]\d{0,2}|1000)$"))
    app.add_handler(CallbackQueryHandler(queue_add_all, pattern=r"^queue_add_all$"))
    app.add_handler(CallbackQueryHandler(queue_add_confirm, pattern=r"^queue_add_confirm$"))
    app.add_handler(CallbackQueryHandler(queue_add_back, pattern=r"^queue_add_back$"))
    app.add_handler(CallbackQueryHandler(queue_stop, pattern=r"^queue_stop$"))
    app.add_handler(CallbackQueryHandler(queue_decision, pattern=r"^queue_(?:yes|no)$"))
    app.add_handler(CallbackQueryHandler(account_view, pattern=r"^account:(?:[1-9]\d{0,2}|1000)$"))
    app.add_handler(CallbackQueryHandler(username_start, pattern=r"^username:(?:[1-9]\d{0,2}|1000)$"))
    app.add_handler(CallbackQueryHandler(refresh_account, pattern=r"^refresh:(?:[1-9]\d{0,2}|1000)$"))
    app.add_handler(CallbackQueryHandler(delete_account, pattern=r"^delete:(?:[1-9]\d{0,2}|1000)$"))
    app.add_handler(CallbackQueryHandler(delete_account_yes, pattern=r"^delete_yes:(?:[1-9]\d{0,2}|1000)$"))
    app.add_handler(CallbackQueryHandler(confirm_username, pattern=r"^confirm_username$"))
    app.add_handler(CallbackQueryHandler(cancel_username, pattern=r"^cancel_username$"))
    app.add_handler(CallbackQueryHandler(return_main_menu, pattern=r"^main_home$"))
    app.add_handler(CallbackQueryHandler(home, pattern=r"^home$"))
    app.add_handler(MessageHandler(filters.Document.ALL, document_handler))
    app.add_handler(MessageHandler(filters.TEXT & ~filters.COMMAND, text_handler))
    app.add_handler(MessageHandler(filters.ALL, ignore_non_txt_while_waiting))
    print(f"Bot started (pid={os.getpid()})", flush=True)
    app.run_polling(drop_pending_updates=True)


if __name__ == "__main__":
    main()
