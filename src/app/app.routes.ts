import { Routes } from '@angular/router';
import { HelloWorldComponent } from './hello-world/hello-world';
import { PageNotFoundComponent } from './page-not-found/page-not-found';
import { CalculatorComponent } from './calculator/calculator';
import { FeedbackComponent } from './feedback/feedback';
import { RegistrationComponent } from './registration/registration';
import { ReactiveRegistrationComponent } from './reactive-registration/reactive-registration';
import { DisneyComponent } from './disney/disney';

export const routes: Routes = [
  { path: 'hello', component: HelloWorldComponent },
  { path: 'calculator', component: CalculatorComponent },
  { path: 'feedback', component: FeedbackComponent },
  { path: 'registration', component: RegistrationComponent },
  { path: 'reactive-registration', component: ReactiveRegistrationComponent },
  { path: 'disney', component: DisneyComponent },
  { path: '', redirectTo: '/hello', pathMatch: 'full' },
  { path: '**', component: PageNotFoundComponent }
];
