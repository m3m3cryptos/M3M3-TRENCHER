import React, { useState } from 'react';
import { View } from 'react-native';
import Svg, { Defs, LinearGradient, Line, Path, Stop } from 'react-native-svg';

import { es } from '../i18n/es';
import { useTheme } from '../theme/ThemeProvider';
import type { TokenName } from '../theme/tokens';
import { AppText } from './components';

const HEIGHT = 140;
const PAD = 6;

/** Pure geometry so it can be tested: points scaled into a width x height box (min..max of the values). */
export function chartPath(points: [number, number][], width: number, height: number): { line: string; area: string } | null {
  if (points.length < 2 || width <= 0) return null;
  const xs = points.map((p) => p[0]);
  const ys = points.map((p) => p[1]);
  const [x0, x1] = [Math.min(...xs), Math.max(...xs)];
  const [y0, y1] = [Math.min(...ys), Math.max(...ys)];
  const sx = (x: number) => (x1 === x0 ? width / 2 : ((x - x0) / (x1 - x0)) * width);
  const sy = (y: number) => (y1 === y0 ? height / 2 : PAD + (1 - (y - y0) / (y1 - y0)) * (height - 2 * PAD));
  const line = points.map((p, i) => `${i === 0 ? 'M' : 'L'}${sx(p[0]).toFixed(1)},${sy(p[1]).toFixed(1)}`).join(' ');
  const area = `${line} L${sx(x1).toFixed(1)},${height} L${sx(x0).toFixed(1)},${height} Z`;
  return { line, area };
}

/**
 * Curve of the wallet's total value across collector snapshots. It only shows what was collected: with fewer than
 * two known points there is no curve (a sentence says so), and gaps are not interpolated into invented values.
 */
export function WalletChart({ points, tone }: { points: [number, number][]; tone: TokenName }): React.JSX.Element {
  const { colors } = useTheme();
  const [width, setWidth] = useState(0);
  const paths = chartPath(points, width, HEIGHT);
  return (
    <View onLayout={(e) => setWidth(e.nativeEvent.layout.width)} style={{ height: HEIGHT, justifyContent: 'center' }} accessibilityLabel={es.wallet.chartLabel}>
      {paths === null ? (
        <AppText variant="small" tone="muted" style={{ textAlign: 'center' }}>
          {es.wallet.noCurve}
        </AppText>
      ) : (
        <Svg width={width} height={HEIGHT}>
          <Defs>
            <LinearGradient id="walletArea" x1="0" y1="0" x2="0" y2="1">
              <Stop offset="0" stopColor={colors[tone]} stopOpacity={0.25} />
              <Stop offset="1" stopColor={colors[tone]} stopOpacity={0} />
            </LinearGradient>
          </Defs>
          {[0.25, 0.5, 0.75].map((f) => (
            <Line key={f} x1={0} x2={width} y1={HEIGHT * f} y2={HEIGHT * f} stroke={colors.line} strokeDasharray="2 6" strokeWidth={1} />
          ))}
          <Path d={paths.area} fill="url(#walletArea)" />
          <Path d={paths.line} stroke={colors[tone]} strokeWidth={2.5} fill="none" strokeLinejoin="round" strokeLinecap="round" />
        </Svg>
      )}
    </View>
  );
}
