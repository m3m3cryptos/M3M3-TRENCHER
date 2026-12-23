import { Canvas, createPicture, Group, Picture } from '@shopify/react-native-skia';
import React, { useEffect, useMemo, useRef } from 'react';
import { useDerivedValue, useFrameCallback, useSharedValue } from 'react-native-reanimated';

import { FRAME_MAX_STEP_S, FRAME_MIN_MS } from './animation';
import { paintDynamic, paintStatic, type PaintModel } from './draw';
import { CANVAS } from './layout';

/** A time with the beams and orbits already in an attractive position, used for the static frame (the mockup starts at 1.8). */
const INITIAL_TIME = 1.8;
const NEVER = -1e9;

/**
 * Skia canvas of the nucleus. The clock is a Reanimated frame callback (UI thread, at most one update per 25 ms) that only
 * runs while `running`; the animated layer is recorded into an SkPicture by a derived value, also on the UI thread, so the
 * JS thread does no per-frame work. When not running, the last frame stays on screen (a static frame); a change of `model`
 * redraws it.
 */
export function NucleusCanvas({
  width,
  height,
  model,
  running,
  resetKey,
}: {
  width: number;
  height: number;
  model: PaintModel;
  running: boolean;
  /** Identifies the displayed token; a change plays the switch ripple while running. */
  resetKey: string;
}): React.JSX.Element {
  const time = useSharedValue(INITIAL_TIME);
  const lastFrame = useSharedValue(-1);
  const switchedAt = useSharedValue(NEVER);
  const modelValue = useSharedValue<PaintModel>({ ...model, animating: running });

  const frame = useFrameCallback((info) => {
    'worklet';
    const now = info.timestamp;
    if (lastFrame.value < 0) {
      lastFrame.value = now;
      return;
    }
    const elapsed = now - lastFrame.value;
    if (elapsed < FRAME_MIN_MS) return;
    time.value += Math.min(elapsed / 1000, FRAME_MAX_STEP_S);
    lastFrame.value = now;
  }, false);

  useEffect(() => {
    frame.setActive(running);
    if (!running) lastFrame.set(-1); // the next resume must not count the time spent paused
  }, [running, frame, lastFrame]);

  useEffect(() => {
    modelValue.set({ ...model, animating: running });
  }, [model, running, modelValue]);

  const previousKey = useRef(resetKey);
  useEffect(() => {
    if (previousKey.current !== resetKey) {
      previousKey.current = resetKey;
      if (running) switchedAt.set(time.get());
    }
  }, [resetKey, running, switchedAt, time]);

  const staticPicture = useMemo(() => createPicture((canvas) => paintStatic(canvas, model.palette), { width: CANVAS.width, height: CANVAS.height }), [model.palette]);
  const picture = useDerivedValue(() => {
    'worklet';
    return createPicture((canvas) => paintDynamic(canvas, modelValue.value, time.value, switchedAt.value), { width: CANVAS.width, height: CANVAS.height });
  });

  return (
    <Canvas style={{ width, height, position: 'absolute', left: 0, top: 0 }} pointerEvents="none" accessible={false} importantForAccessibility="no-hide-descendants">
      <Group transform={[{ scale: width / CANVAS.width }]}>
        <Picture picture={staticPicture} />
        <Picture picture={picture} />
      </Group>
    </Canvas>
  );
}
