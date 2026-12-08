import { TitleCasePipe } from '@angular/common';
import { ChangeDetectionStrategy, Component, input } from '@angular/core';

import type { GpuNode } from '../broker-models';

@Component({
  selector: 'broker-node-pool',
  imports: [TitleCasePipe],
  templateUrl: './node-pool.html',
  styleUrls: ['../dashboard-panel.css', './node-pool.css'],
  changeDetection: ChangeDetectionStrategy.OnPush,
})
export class NodePool {
  readonly nodes = input.required<readonly GpuNode[]>();
  readonly nodeLimit = input.required<number>();

  protected nodeId(id: number) {
    return `N-${String(id).padStart(3, '0')}`;
  }
}
