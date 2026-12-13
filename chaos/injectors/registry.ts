// Every injector by name (the experiment schema's `inject[].action` enum lists the same names).
import { alertMisroute, alertStyle } from './alerting.ts';
import { diskFill, ioThrottle } from './disk.ts';
import { deployBad, metricLabel, valuesOverride } from './helm.ts';
import { netDelay, netLoss, netPartition } from './net.ts';
import { nodeDrain, nodeStop } from './node.ts';
import { podKill } from './pod.ts';
import { pauseConsumer, scale, stopComponent } from './scale.ts';
import { cpuStress } from './stress.ts';
import { terraformDrift, terraformInterrupt } from './terraform.ts';
import type { Injector } from './types.ts';

export const INJECTORS: Record<string, Injector> = Object.fromEntries(
  [podKill, nodeDrain, nodeStop, netDelay, netLoss, netPartition, diskFill, cpuStress, ioThrottle, deployBad, valuesOverride, scale, pauseConsumer, metricLabel, stopComponent, alertMisroute, terraformDrift, terraformInterrupt, alertStyle].map((i) => [i.name, i]),
);
