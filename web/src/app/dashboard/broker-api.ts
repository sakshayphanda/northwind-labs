import { HttpClient } from '@angular/common/http';
import { Injectable, inject } from '@angular/core';
import { firstValueFrom } from 'rxjs';

import type { BrokerState, Job, JobSubmission } from './broker-models';

@Injectable({ providedIn: 'root' })
export class BrokerApi {
  private readonly http = inject(HttpClient);

  getState(lookback: string) {
    const params = lookback === '0' ? undefined : { lookback };
    return firstValueFrom(this.http.get<BrokerState>('/api/state', { params }));
  }

  advanceClock(seconds: number) {
    return firstValueFrom(this.http.post<{ now: number }>('/api/clock/advance', { seconds }));
  }

  cancelJob(jobId: number) {
    return firstValueFrom(this.http.post<Job>(`/api/jobs/${jobId}/cancel`, {}));
  }

  submitJob(job: JobSubmission, key: string) {
    return firstValueFrom(this.http.post<Job>('/api/jobs', job, {
      headers: { 'Idempotency-Key': key },
    }));
  }
}
