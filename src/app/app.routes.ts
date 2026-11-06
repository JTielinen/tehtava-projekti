import { Routes } from '@angular/router';
import { HelloWorldComponent } from './hello-world/hello-world';
import { PageNotFoundComponent } from './page-not-found/page-not-found';
import { CalculatorComponent } from './calculator/calculator';
import { FeedbackComponent } from './feedback/feedback';
import { RegistrationComponent } from './registration/registration';

export const routes: Routes = [
  { path: 'hello', component: HelloWorldComponent },
  { path: 'calculator', component: CalculatorComponent },
  { path: 'feedback', component: FeedbackComponent },
  { path: 'registration', component: RegistrationComponent },
  { path: '', redirectTo: '/hello', pathMatch: 'full' },
  { path: '**', component: PageNotFoundComponent }
];