import type * as messages from '$lib/paraglide/messages.js';

export type ChartLabel = {
  [Key in keyof typeof messages]: (typeof messages)[Key] extends () => string ? Key : never;
}[keyof typeof messages];
