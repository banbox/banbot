import type { OverlayTemplate } from 'klinecharts';
import type { TradeInfo } from '../types';
import { measureBox, pickEdge, tradeBox } from './tradeBox';

const trade: OverlayTemplate = {
	name: 'trade',
	lock: true,
	totalStep: 3,
	needDefaultPointFigure: true,
	needDefaultXAxisFigure: true,
	needDefaultYAxisFigure: true,
	createPointFigures: ({ coordinates, overlay, bounding }) => {
		if (coordinates.length <= 1) return [];
		const data = overlay.extendData as TradeInfo;
		const pt1 = coordinates[0];
		const pt2 = coordinates[1];
		// eslint-disable-next-line @typescript-eslint/no-explicit-any -- klinecharts overlay/indicator/event payloads are untyped at this boundary
		const line_styles: Record<string, any> = { size: 2 };
		if (data && data.line_color) {
			line_styles['color'] = data.line_color;
		}
		const line_fig = {
			type: 'line',
			attrs: { coordinates: [pt1, pt2] },
			styles: line_styles
		};
		if (!data.active && !data.selected) return [line_fig];
		// 被选中，显示提示框：靠图表上/下边缘，入场与出场尽量分居两侧
		const inEdge = pickEdge(pt1, measureBox(data.in_text, bounding), bounding);
		const inBox = tradeBox(data.in_text, pt1, bounding, inEdge, data.in_color);
		let outEdge = pickEdge(pt2, measureBox(data.out_text, bounding), bounding);
		let outBox = tradeBox(
			data.out_text,
			pt2,
			bounding,
			outEdge,
			data.out_color,
			data.out_pnl_line === undefined
				? undefined
				: { line: data.out_pnl_line, value: data.out_pnl ?? 0 }
		);
		if (outEdge === inEdge && outBox.left < inBox.right && inBox.left < outBox.right) {
			outEdge = inEdge === 'top' ? 'bottom' : 'top';
			outBox = tradeBox(
				data.out_text,
				pt2,
				bounding,
				outEdge,
				data.out_color,
				data.out_pnl_line === undefined
					? undefined
					: { line: data.out_pnl_line, value: data.out_pnl ?? 0 }
			);
		}
		return [line_fig, ...inBox.figures, ...outBox.figures];
	},
	// eslint-disable-next-line @typescript-eslint/no-explicit-any -- klinecharts overlay/indicator/event payloads are untyped at this boundary
	onSelected: (e: any) => {
		const data = e.overlay.extendData as TradeInfo;
		data.selected = true;
		return false;
	},
	// eslint-disable-next-line @typescript-eslint/no-explicit-any -- klinecharts overlay/indicator/event payloads are untyped at this boundary
	onDeselected: (e: any) => {
		const data = e.overlay.extendData as TradeInfo;
		data.selected = false;
		return false;
	},
	// eslint-disable-next-line @typescript-eslint/no-explicit-any -- klinecharts overlay/indicator/event payloads are untyped at this boundary
	onMouseEnter: (e: any) => {
		const data = e.overlay.extendData as TradeInfo;
		data.active = true;
		return false;
	},
	// eslint-disable-next-line @typescript-eslint/no-explicit-any -- klinecharts overlay/indicator/event payloads are untyped at this boundary
	onMouseLeave: (e: any) => {
		const data = e.overlay.extendData as TradeInfo;
		data.active = false;
		return false;
	}
};

export default trade;
