import { derived, get, writable } from 'svelte/store';

export const TIMEZONE_STORAGE_KEY = 'banbot-timezone';
export const BROWSER_TIMEZONE = 'browser';

function validPreference(value: unknown): string {
  if (typeof value !== 'string' || !value || value === BROWSER_TIMEZONE) return BROWSER_TIMEZONE;
  try {
    new Intl.DateTimeFormat('en', { timeZone: value });
    return value;
  } catch {
    return BROWSER_TIMEZONE;
  }
}

const preference = writable(BROWSER_TIMEZONE);
export const timezonePreference = { subscribe: preference.subscribe };
export const displayTimezone = derived(preference, (value) =>
  value === BROWSER_TIMEZONE ? Intl.DateTimeFormat().resolvedOptions().timeZone : value
);

export function curTZ(): string {
  return get(displayTimezone);
}

let initialized = false;

export function initTimezone() {
  if (initialized || typeof window === 'undefined') return;
  initialized = true;
  try {
    preference.set(validPreference(window.localStorage.getItem(TIMEZONE_STORAGE_KEY)));
  } catch {
    // The browser timezone still works when storage is unavailable.
  }
  window.addEventListener('storage', (event) => {
    if (event.key === TIMEZONE_STORAGE_KEY || event.key === null) {
      preference.set(validPreference(event.newValue));
    }
  });
}

export function setTimezone(value: string) {
  const next = validPreference(value);
  preference.set(next);
  try {
    window.localStorage.setItem(TIMEZONE_STORAGE_KEY, next);
  } catch {
    // Keep the selected timezone for the current page.
  }
}
