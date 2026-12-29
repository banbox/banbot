// Generates src/lib/paraglide for the commands that do not run vite (check, test, lint).
import { compile } from '@inlang/paraglide-js';
import { paraglideOptions } from '../paraglide.config.js';

process.chdir(new URL('..', import.meta.url).pathname);
await compile(paraglideOptions);
