import * as kc from 'klinecharts';
import type {Bounding, Coordinate, OverlayFigure} from 'klinecharts';
import {chartPalette} from '../coms';
import type {TradeInfo} from '../types';

/**
 * 订单标记的提示框：面板令牌样式（base-100 底、1px base-300 边线、base-content 文字、4px 圆角）。
 * 文字自动换行，宽度上限 20rem，靠图表上/下边缘放置并限制在图表可视宽度内，不盖住蜡烛。
 * trade 与 note 两个 overlay 共用。
 */

export type BoxEdge = 'top' | 'bottom'

const FONT_SIZE = 12
const LINE_HEIGHT = FONT_SIZE * 1.5
const PAD_X = 8
const PAD_Y = 6
const MARGIN = 6
/** 图表顶部有行情图例（窄图表会折成多行），靠上放置时让开 */
function topMargin(bounding: Bounding): number {
  return bounding.width < 520 ? 100 : bounding.width < 760 ? 56 : 34
}
const MAX_BOX_WIDTH = 320

export interface TradeBox {
  figures: OverlayFigure[]
  edge: BoxEdge
  left: number
  right: number
}

function wrapLine(line: string, maxWidth: number, family: string): string[] {
  const width = (text: string) => kc.utils.calcTextWidth(text, FONT_SIZE, undefined, family)
  if (width(line) <= maxWidth) return [line]
  const out: string[] = []
  let cur = ''
  for (const ch of line) {
    if (cur && width(cur + ch) > maxWidth) {
      const space = cur.lastIndexOf(' ')
      if (space > 0 && ch !== ' ') {
        out.push(cur.slice(0, space))
        cur = cur.slice(space + 1) + ch
      } else {
        out.push(cur)
        cur = ch === ' ' ? '' : ch
      }
    } else {
      cur += ch
    }
  }
  if (cur) out.push(cur)
  return out
}

export function boxHeight(lineCount: number): number {
  return PAD_Y * 2 + FONT_SIZE * lineCount * 1.5 - FONT_SIZE * 0.5
}

/** 按 20rem 上限与图表宽度换行；返回换行后的行，以及每个原始行在其中的起始序号 */
function layoutText(text: string, bounding: Bounding, family: string) {
  const maxText = Math.max(80, Math.min(MAX_BOX_WIDTH, bounding.width - MARGIN * 2) - PAD_X * 2)
  const lines: string[] = []
  const starts: number[] = []
  text.split('\n').forEach(raw => {
    starts.push(lines.length)
    lines.push(...wrapLine(raw, maxText, family))
  })
  return {lines, starts}
}

/** 估算提示框高度，用于决定放在哪条边 */
export function measureBox(text: string, bounding: Bounding): number {
  return boxHeight(layoutText(text, bounding, chartPalette().fontFamily).lines.length)
}

/**
 * 选择靠近锚点的图表边缘；锚点离该边太近会被盖住时换到另一边。
 * avoid 为另一个提示框已占用的边与水平范围，重叠时换边。
 */
export function pickEdge(anchor: Coordinate, height: number, bounding: Bounding): BoxEdge {
  const nearTop = anchor.y < bounding.height / 2
  const room = height + topMargin(bounding) + 12
  if (nearTop) return anchor.y < room ? 'bottom' : 'top'
  return bounding.height - anchor.y < room ? 'top' : 'bottom'
}

export function tradeBox(text: string, anchor: Coordinate, bounding: Bounding, edge: BoxEdge,
                         lineColor: string, pnl?: {line: number, value: number}): TradeBox {
  const c = chartPalette()
  const {lines, starts} = layoutText(text, bounding, c.fontFamily)
  const pnlIdx = pnl && pnl.line >= 0 && pnl.line < starts.length ? starts[pnl.line] : -1
  // 盈亏行单独用涨跌色叠画，主文本里留空行占位
  const shown = lines.map((l, i) => i === pnlIdx ? ' ' : l)
  const textWidth = Math.max(...lines.map(l => kc.utils.calcTextWidth(l, FONT_SIZE, undefined, c.fontFamily)))
  const width = textWidth + PAD_X * 2
  const height = boxHeight(lines.length)
  const left = Math.max(MARGIN, Math.min(anchor.x - width / 2, bounding.width - width - MARGIN))
  const top = edge === 'top' ? topMargin(bounding) : Math.max(MARGIN, bounding.height - height - MARGIN)
  const figures: OverlayFigure[] = [{
    type: 'textBox',
    attrs: {x: left, y: top, text: shown.join('\n'), align: 'left', baseline: 'top'},
    ignoreEvent: true,
    styles: {
      style: kc.PolygonType.StrokeFill,
      color: c.text,
      size: FONT_SIZE,
      family: c.fontFamily,
      paddingLeft: PAD_X, paddingRight: PAD_X, paddingTop: PAD_Y, paddingBottom: PAD_Y,
      backgroundColor: c.bg,
      borderColor: c.border,
      borderSize: 1,
      borderRadius: 4,
    }
  }]
  if (pnl && pnlIdx >= 0) {
    figures.push({
      type: 'text',
      attrs: {x: left + PAD_X, y: top + PAD_Y + pnlIdx * LINE_HEIGHT, text: lines[pnlIdx], align: 'left', baseline: 'top'},
      ignoreEvent: true,
      styles: {
        style: kc.PolygonType.Fill,
        color: pnl.value > 0 ? c.up : pnl.value < 0 ? c.down : c.text,
        size: FONT_SIZE, family: c.fontFamily,
        paddingLeft: 0, paddingRight: 0, paddingTop: 0, paddingBottom: 0,
        backgroundColor: 'transparent', borderColor: 'transparent', borderSize: 0,
      }
    })
  }
  // 锚点到提示框的引线
  const edgeY = edge === 'top' ? top + height : top
  const lineX = Math.max(left, Math.min(anchor.x, left + width))
  figures.push({
    type: 'line',
    attrs: {coordinates: [anchor, {x: lineX, y: edgeY}]},
    ignoreEvent: true,
    styles: {size: 1, color: lineColor}
  })
  return {figures, edge, left, right: left + width}
}
