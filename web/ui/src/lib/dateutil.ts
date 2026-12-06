import dayjs from "dayjs"
import customParseFormat from 'dayjs/plugin/customParseFormat'
import utc from 'dayjs/plugin/utc'
import {type Period} from "./kline/types";
import * as kc from 'klinecharts';
import { BROWSER_TIMEZONE, curTZ } from './stores/timezone';

dayjs.extend(utc)
dayjs.extend(customParseFormat)

const secs_min = 60
const secs_hour = secs_min * 60
const secs_day = secs_hour * 24
const secs_week = secs_day * 7
const secs_mon = secs_day * 30
const secs_year = secs_day * 365
const timezone_map = {
  [BROWSER_TIMEZONE]: 'browser_timezone',
  'UTC': 'utc',
  'Pacific/Honolulu': 'honolulu',
  'America/Juneau': 'juneau',
  'America/Los_Angeles': 'los_angeles',
  'America/Chicago': 'chicago',
  'America/Toronto': 'toronto',
  'America/Sao_Paulo': 'sao_paulo',
  'Europe/London': 'london',
  'Europe/Berlin': 'berlin',
  'Asia/Bahrain': 'bahrain',
  'Asia/Dubai': 'dubai',
  'Asia/Ashkhabad': 'ashkhabad',
  'Asia/Almaty': 'almaty',
  'Asia/Bangkok': 'bangkok',
  'Asia/Shanghai': 'shanghai',
  'Asia/Tokyo': 'tokyo',
  'Australia/Sydney': 'sydney',
  'Pacific/Guadalcanal': 'guadalcanal',
  'Pacific/Auckland': 'auckland',
} as const

const wallFormats = [
  'YYYY-MM-DDTHH:mm:ss.SSS', 'YYYY-MM-DDTHH:mm:ss', 'YYYY-MM-DDTHH:mm',
  'YYYY-MM-DD HH:mm:ss.SSS', 'YYYY-MM-DD HH:mm:ss', 'YYYY-MM-DD HH:mm', 'YYYY-MM-DD',
  'YYYY/MM/DD HH:mm:ss.SSS', 'YYYY/MM/DD HH:mm:ss', 'YYYY/MM/DD HH:mm', 'YYYY/MM/DD',
  'YYYYMMDDHHmmss', 'YYYYMMDDHHmm', 'YYYYMMDD', 'YYMMDD', 'MMDD',
];

const offsetFormatters = new Map<string, Intl.DateTimeFormat>();

function offsetAt(ms: number, zone: string): number {
  let formatter = offsetFormatters.get(zone);
  if (!formatter) {
    formatter = new Intl.DateTimeFormat('en', { timeZone: zone, timeZoneName: 'longOffset' });
    offsetFormatters.set(zone, formatter);
  }
  const name = formatter.formatToParts(ms).find((part) => part.type === 'timeZoneName')?.value;
  const match = /^GMT([+-])(\d{2}):(\d{2})(?::(\d{2}))?$/.exec(name ?? '');
  if (!match) return 0;
  const [, sign, hours, minutes, seconds = '0'] = match;
  return (sign === '-' ? -1 : 1) * (Number(hours) * 3600 + Number(minutes) * 60 + Number(seconds)) * 1000;
}

export function getUTCStamp(): number {
  return Date.now();
}

function parseAbsoluteTime(value: string): number | undefined {
  if (/^-?\d{10}$/.test(value)) return Number(value) * 1000;
  if (/^-?\d{13}$/.test(value)) return Number(value);
  const iso = /^(\d{4}-\d{2}-\d{2})[T ](\d{2}:\d{2}:\d{2})(\.\d+)?(Z|[+-]\d{2}:?\d{2})$/i.exec(value);
  if (!iso) return undefined;
  const [, date, time, fraction = '', offset] = iso;
  if (!dayjs.utc(`${date}T${time}`, 'YYYY-MM-DDTHH:mm:ss', true).isValid()) return NaN;
  return Date.parse(`${date}T${time}${fraction}${offset}`);
}

function parseWallTimeAsUTC(value: string): number {
  for (const format of wallFormats) {
    const parsed = dayjs.utc(value, format, true);
    if (parsed.isValid()) return parsed.valueOf();
  }
  return NaN;
}

// User-entered wall time is interpreted in the selected timezone.
// Empty filters map to zero. Invalid, skipped and repeated wall times map to NaN.
export function parseInputTime(value: string, zone = curTZ()): number {
  value = value.trim();
  if (!value) return 0;
  const absolute = parseAbsoluteTime(value);
  if (absolute !== undefined) return absolute;
  const wall = parseWallTimeAsUTC(value);
  if (!Number.isFinite(wall)) return NaN;

  // Sample on both sides of the wall time to include offsets before and after a transition.
  const day = secs_day * 1000;
  const offsets = new Set([offsetAt(wall - day, zone), offsetAt(wall, zone), offsetAt(wall + day, zone)]);
  const matches = [...offsets].map((offset) => wall - offset)
    .filter((candidate) => candidate + offsetAt(candidate, zone) === wall);
  return matches.length === 1 ? matches[0] : NaN;
}

// Server values lacking an offset may be parsed here only when their schema guarantees UTC.
export function parseServerUTC(value: string): number {
  value = value.trim();
  return parseAbsoluteTime(value) ?? parseWallTimeAsUTC(value);
}

export function formatInstant(ms: number, template: string, zone: string): string {
  if (!Number.isFinite(ms) || Math.abs(ms) > 8.64e15) return '-';
  const offset = offsetAt(ms, zone);
  const absMinutes = Math.trunc(Math.abs(offset) / 60000);
  const hours = String(Math.floor(absMinutes / 60)).padStart(2, '0');
  const minutes = String(absMinutes % 60).padStart(2, '0');
  const sign = offset < 0 ? '-' : '+';
  const format = template.replace(/\[[^\]]*\]|ZZ?/g, (part) => {
    if (part === 'Z') return `[${sign}${hours}:${minutes}]`;
    if (part === 'ZZ') return `[${sign}${hours}${minutes}]`;
    return part;
  });
  return dayjs.utc(ms + offset).format(format);
}

export function formatLogTimes(text: string, zone: string): string {
  // The legacy logger used Go's process-wide UTC with no offset in its slash-date prefix.
  const prefix = /^(\d{4}\/\d{2}\/\d{2} \d{2}:\d{2}:\d{2}\.\d{3})( [+-]\d{2}:\d{2})?(?=[ \t]|\r?$)/gm;
  return text.replace(prefix, (original, timestamp: string, offset?: string) => {
    const ms = offset
      ? parseServerUTC(timestamp.replaceAll('/', '-') + offset.trim())
      : parseServerUTC(timestamp);
    return Number.isFinite(ms) ? formatInstant(ms, 'YYYY/MM/DD HH:mm:ss.SSS Z', zone) : original;
  });
}

export function fmtDateStr(date_ts: number, template = 'YYYY-MM-DD HH:mm:ss', zone = curTZ()): string {
  if (!date_ts) return '-';
  const ms = Math.abs(date_ts) >= 1e11 ? date_ts : date_ts * 1000;
  return formatInstant(ms, template, zone);
}

export function fmtDateStrTZ(date_ts: number, template = 'YYYY-MM-DD HH:mm:ssZZ', zone = curTZ()): string {
  return fmtDateStr(date_ts, template, zone);
}

/**
 * 界面统一的时间写法：按显示时区写成 YYYY-MM-DD HH:mm:ss；compact 为 MM-DD HH:mm:ss（同年同屏的紧凑位置）。
 * 接受毫秒/秒时间戳或带时区的服务端时间字符串；空值与无法解析的值返回 fallback。
 * 模板里把 $displayTimezone 作为 zone 传入，切换时区时才会重新渲染。
 */
export function fmtTime(value: unknown, zone = curTZ(), compact = false, fallback = '-'): string {
  if (value === null || value === undefined || value === '' || value === 0) return fallback;
  let ms: number;
  if (typeof value === 'number') ms = Math.abs(value) >= 1e11 ? value : value * 1000;
  else if (value instanceof Date) ms = value.getTime();
  else {
    const text = String(value).trim();
    ms = parseServerUTC(text);
    if (!Number.isFinite(ms)) ms = Date.parse(text);
  }
  if (!Number.isFinite(ms) || ms === 0) return fallback;
  return formatInstant(ms, compact ? 'MM-DD HH:mm:ss' : 'YYYY-MM-DD HH:mm:ss', zone);
}

export function fmtDuration(cost_secs: number){
  if(!cost_secs)return '00:00'
  return dayjs.utc(cost_secs * 1000).format('HH:mm')
}

export function fmtDurationDays(cost_secs: number){
  // 将秒数转换为天数，不足一天的按一天算，超过30天的前面显示XX月
  let days = Math.ceil(cost_secs / secs_day)
  let result = ''
  if(days > 30){
    result = `${Math.floor(days / 30)} Mons`
    days = days % 30
  }
  result += ` ${days} Days`
  return result
}

export function adjustFromTo(period: Period, toTimestamp: number, count: number) {
  let to = toTimestamp
  let from = to
  switch (period.timespan) {
    case 'minute': {
      to = to - (to % (60 * 1000))
      from = to - count * period.multiplier * 60 * 1000
      break
    }
    case 'hour': {
      to = to - (to % (60 * 60 * 1000))
      from = to - count * period.multiplier * 60 * 60 * 1000
      break
    }
    case 'day': {
      to = to - (to % (60 * 60 * 1000))
      from = to - count * period.multiplier * 24 * 60 * 60 * 1000
      break
    }
    case 'week': {
      const date = dayjs.utc(to).startOf('day');
      to = date.subtract((date.day() + 6) % 7, 'day').valueOf();
      from = to - count * period.multiplier * secs_week * 1000;
      break
    }
    case 'month': {
      const date = dayjs.utc(to).startOf('month');
      to = date.valueOf();
      from = date.subtract(count * period.multiplier, 'month').valueOf();
      break
    }
  }
  return [from, to]
}

export function TFToSecs(timeframe?: string): number{
  if(!timeframe)return 0
  const unit = timeframe.substring(timeframe.length - 1);
  const amount = parseInt(timeframe.substring(0, timeframe.length - 1))
  let scale = 0
  if(unit == 'y'){
    scale = 31536000 // 60 * 60 * 24 * 365
  }
  else if(unit == 'M'){
    scale = 2592000  // 60 * 60 * 24 * 30
  }
  else if(unit == 'w'){
    scale = 604800 // 60 * 60 * 24 * 7
  }
  else if(unit == 'd'){
    scale = 86400 // 60 * 60 * 24
  }
  else if(unit == 'h'){
    scale = 3600
  }
  else if(unit == 'm'){
    scale = 60
  }
  else if(unit == 's'){
    scale = 1
  }
  else{
    throw Error(`unsupport timeframe: ${timeframe}`)
  }
  return scale * amount
}


export function secsToTF(secs: number): string{
  if(secs > secs_year){
    return `${Math.floor(secs / secs_year)}y`
  }
  else if(secs > secs_mon){
    return `${Math.floor(secs / secs_mon)}M`
  }
  else if(secs > secs_week){
    return `${Math.floor(secs / secs_week)}w`
  }
  else if(secs > secs_day){
    return `${Math.floor(secs / secs_day)}d`
  }
  else if(secs > secs_hour){
    return `${Math.floor(secs / secs_hour)}h`
  }
  else if(secs > secs_min){
    return `${Math.floor(secs / secs_min)}m`
  }
  return `${Math.floor(secs)}s`
}


export function makeFormatDate(timespan: string, zone: string) {
  const patterns: Record<string, [string, string]> = {
    second: ['HH:mm:ss', 'YYYY-MM-DD HH:mm:ss'],
    minute: ['HH:mm', 'YYYY-MM-DD HH:mm'],
    hour: ['MM-DD HH:mm', 'YYYY-MM-DD HH:mm'],
    day: ['YYYY-MM-DD', 'YYYY-MM-DD'],
    week: ['YYYY-MM-DD', 'YYYY-MM-DD'],
    month: ['YYYY-MM', 'YYYY-MM-DD'],
    year: ['YYYY', 'YYYY-MM-DD'],
  };
  const [axis, detail] = patterns[timespan] ?? ['YYYY-MM-DD HH:mm', 'YYYY-MM-DD HH:mm'];
  return (timestamp: number, _format: string, type: kc.FormatDateType) =>
    formatInstant(timestamp, type === kc.FormatDateType.XAxis ? axis : detail, zone);
}

export function getTimezoneSelectOptions () {
  return Object.entries(timezone_map).map(([key, text]) => ({ key, text }));
}

export function StampToYMD(dateMs: number) {
  const date = new Date(dateMs);
  const year = date.getUTCFullYear().toString();
  const month = (date.getUTCMonth() + 1).toString().padStart(2, '0');
  const day = date.getUTCDate().toString().padStart(2, '0');
  return `${year}${month}${day}`;
}