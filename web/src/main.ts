import { bootstrapApplication } from '@angular/platform-browser';

import { appConfig } from './app/app.config';
import { Dashboard } from './app/dashboard/dashboard';

bootstrapApplication(Dashboard, appConfig).catch(console.error);
