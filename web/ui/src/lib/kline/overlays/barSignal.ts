/**
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at

 * http://www.apache.org/licenses/LICENSE-2.0

 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

import type { OverlayFigure, OverlayTemplate } from 'klinecharts';
import { getTagFigures } from '../indicators/ktools';

const barSignal: OverlayTemplate = {
	name: 'barSignal',
	totalStep: 2,
	createPointFigures: ({ overlay, coordinates }) => {
		const data = overlay.extendData;
		if (
			typeof data !== 'object' ||
			data === null ||
			!('postion' in data) ||
			(data.postion !== 'top' && data.postion !== 'bottom') ||
			!('text' in data) ||
			typeof data.text !== 'string' ||
			!('bgColor' in data) ||
			typeof data.bgColor !== 'string'
		)
			return [];
		const { postion, text, bgColor } = data;
		const result: OverlayFigure[] = [];
		coordinates.forEach((coord) => {
			result.push(...getTagFigures(coord, postion, text, bgColor));
		});
		return result;
	}
};

export default barSignal;
