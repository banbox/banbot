import type {OverlayTemplate} from 'klinecharts';
import type {TradeInfo} from "../types";
import {measureBox, pickEdge, tradeBox} from "./tradeBox";

/**
 * 在某个点显示一个标签。
 * 标签中可以是多行文本。
 * 此overlay从trade缩减一半得到。
 * 如需修改代码，请一并修改trade
 */

const note: OverlayTemplate = {
  name: 'note',
  lock: true,
  totalStep: 2,
  needDefaultPointFigure: true,
  needDefaultXAxisFigure: true,
  needDefaultYAxisFigure: true,
  createPointFigures: ({coordinates, overlay, bounding}) => {
    if (coordinates.length == 0) return []
    const data = overlay.extendData as TradeInfo;
    const pt1 = coordinates[0]
    const edge = pickEdge(pt1, measureBox(data.in_text, bounding), bounding)
    return tradeBox(data.in_text, pt1, bounding, edge, data.in_color ?? data.line_color).figures
  },
}

export default note;
