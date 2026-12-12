import arrow from './arrow';

import circle from './circle';
import rect from './rect';
import parallelogram from './parallelogram';
import triangle from './triangle';
import fibonacciCircle from './fibonacciCircle';
import fibonacciSegment from './fibonacciSegment';
import fibonacciSpiral from './fibonacciSpiral';
import fibonacciSpeedResistanceFan from './fibonacciSpeedResistanceFan';
import fibonacciExtension from './fibonacciExtension';
import gannBox from './gannBox';
import threeWaves from './threeWaves';
import fiveWaves from './fiveWaves';
import eightWaves from './eightWaves';
import anyWaves from './anyWaves';
import abcd from './abcd';
import xabcd from './xabcd';
import barSignal from './barSignal';
import ruler from './ruler';
import trade from './trade';
import note from './note';
import type { OverlayTemplate } from 'klinecharts';

const overlays = [
	arrow,
	circle,
	rect,
	triangle,
	parallelogram,
	fibonacciCircle,
	fibonacciSegment,
	fibonacciSpiral,
	fibonacciSpeedResistanceFan,
	fibonacciExtension,
	gannBox,
	threeWaves,
	fiveWaves,
	eightWaves,
	anyWaves,
	abcd,
	xabcd,
	barSignal,
	ruler,
	trade,
	note
];

export const overlayMap: Record<string, OverlayTemplate> = {
	arrow,
	circle,
	rect,
	triangle,
	parallelogram,
	fibonacciCircle,
	fibonacciSegment,
	fibonacciSpiral,
	fibonacciSpeedResistanceFan,
	fibonacciExtension,
	gannBox,
	threeWaves,
	fiveWaves,
	eightWaves,
	anyWaves,
	abcd,
	xabcd,
	barSignal,
	ruler,
	trade,
	note
};

export default overlays;
