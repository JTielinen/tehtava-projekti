import { Component } from '@angular/core';
import { CommonModule } from '@angular/common';
import { MatSliderModule } from '@angular/material/slider';
import { MatCardModule } from '@angular/material/card';
import { Question } from '../models/question';

@Component({
  selector: 'app-feedback',
  standalone: true,
  imports: [
    CommonModule,
    MatSliderModule,
    MatCardModule
  ],
  templateUrl: './feedback.html',
  styleUrl: './feedback.css'
})
export class FeedbackComponent {
  questions: Question[] = [
    new Question('Miten mielestäsi Angularin opiskelu on sujunut?'),
    new Question('Miten hyödyllisenä pidät Angular Material -komponentteja?'),
    new Question('Miten arvioit omaa ajankäyttöäsi tehtävien parissa?')
  ];

  onSliderChange(question: Question, value: number): void {
    question.setFeedback(value);
  }
}