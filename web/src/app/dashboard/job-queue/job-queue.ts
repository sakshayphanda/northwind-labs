import { TitleCasePipe } from '@angular/common';
import { ChangeDetectionStrategy, Component, computed, input, model, output } from '@angular/core';

import type { Job } from '../broker-models';

export type JobTab = 'queued' | 'running' | 'history';

@Component({
  selector: 'broker-job-queue',
  imports: [TitleCasePipe],
  templateUrl: './job-queue.html',
  styleUrls: ['../dashboard-panel.css', './job-queue.css'],
  changeDetection: ChangeDetectionStrategy.OnPush,
})
export class JobQueue {
  readonly jobs = input.required<readonly Job[]>();
  readonly now = input.required<number>();
  readonly queuedCount = input.required<number>();
  readonly runningCount = input.required<number>();
  readonly busy = input.required<boolean>();
  readonly tab = model<JobTab>('queued');
  readonly team = model('');
  readonly cancelRequested = output<number>();

  protected readonly teams = computed(() => [...new Set(this.jobs().map(job => job.team))].sort());
  protected readonly visibleJobs = computed(() => {
    const tab = this.tab();
    const team = this.team();
    return this.jobs().filter(job => {
      const isCurrent = job.status === 'queued' || job.status === 'running';
      const match = tab === 'history' ? !isCurrent : job.status === tab;
      return match && (!team || team === job.team);
    });
  });

  protected jobId(id: number) {
    return `J-${String(id).padStart(4, '0')}`;
  }

  protected waitMinutes(job: Job) {
    return Math.floor(((job.started_at ?? this.now()) - job.submitted_at) / 60);
  }
}
