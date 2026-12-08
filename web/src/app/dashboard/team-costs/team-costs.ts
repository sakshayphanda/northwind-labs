import { CurrencyPipe, DecimalPipe, TitleCasePipe } from '@angular/common';
import { ChangeDetectionStrategy, Component, computed, input, output } from '@angular/core';

import type { CostReport } from '../broker-models';

@Component({
  selector: 'broker-team-costs',
  imports: [CurrencyPipe, DecimalPipe, TitleCasePipe],
  templateUrl: './team-costs.html',
  styleUrls: ['../dashboard-panel.css', './team-costs.css'],
  changeDetection: ChangeDetectionStrategy.OnPush,
})
export class TeamCosts {
  readonly report = input.required<CostReport>();
  readonly windowSeconds = input.required<string>();
  readonly busy = input.required<boolean>();
  readonly windowChanged = output<string>();

  protected readonly costRows = computed(() => [...this.report().teams].sort(
    (a, b) => b.cost_usd - a.cost_usd || a.team.localeCompare(b.team),
  ));
}
